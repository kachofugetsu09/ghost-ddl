package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const (
	masterDSN = "root:rootpwd@tcp(127.0.0.1:3307)/demo"
	slave1DSN = "root:rootpwd@tcp(127.0.0.1:3308)/demo"
	slave2DSN = "root:rootpwd@tcp(127.0.0.1:3309)/demo"

	// 并发 DROP 的 goroutine 数量
	dropWorkers = 50
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go handleSignal(cancel)

	if err := run(ctx); err != nil && ctx.Err() == nil {
		logError("main", "%v", err)
	}
}

func run(ctx context.Context) error {
	masterDB, err := openDB("master", masterDSN, 200)
	if err != nil {
		return err
	}
	defer masterDB.Close()

	slave1DB, err := openDB("slave1", slave1DSN, 0)
	if err != nil {
		return err
	}
	defer slave1DB.Close()

	slave2DB, err := openDB("slave2", slave2DSN, 0)
	if err != nil {
		return err
	}
	defer slave2DB.Close()

	if err := pingDB("master", masterDB); err != nil {
		return err
	}
	if err := pingDB("slave1", slave1DB); err != nil {
		return err
	}
	if err := pingDB("slave2", slave2DB); err != nil {
		return err
	}
	logInfo("setup", "已连接主库和两个从库")

	if err := prepareSchema(masterDB); err != nil {
		return err
	}
	logInfo("setup", "表结构准备完成")

	var wg sync.WaitGroup
	startMonitor(ctx, &wg, "slave1", slave1DB)
	startMonitor(ctx, &wg, "slave2", slave2DB)

	logInfo("runner", "开始执行，worker 数量: %d", dropWorkers)

	for round := 1; ctx.Err() == nil; round++ {
		logInfo("runner", "第 %d 轮", round)
		if err := executeBugSQL(ctx, masterDB); err != nil && ctx.Err() == nil {
			logWarn("runner", "执行失败: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	wg.Wait()
	return nil
}

func handleSignal(cancel context.CancelFunc) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logWarn("signal", "收到退出信号，停止中")
	cancel()
}

func openDB(name, dsn string, maxOpen int) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("%s 连接失败: %w", name, err)
	}
	if maxOpen > 0 {
		db.SetMaxOpenConns(maxOpen)
	}
	return db, nil
}

func pingDB(name string, db *sql.DB) error {
	if err := db.Ping(); err != nil {
		return fmt.Errorf("%s ping 失败: %w", name, err)
	}
	logInfo(name, "连接就绪")
	return nil
}

func startMonitor(ctx context.Context, wg *sync.WaitGroup, name string, db *sql.DB) {
	wg.Add(1)
	go monitorSlave(ctx, wg, name, db)
}

func prepareSchema(db *sql.DB) error {
	sqls := []string{
		"CREATE DATABASE IF NOT EXISTS demo",
		"USE demo",
		"DROP TABLE IF EXISTS drop_if_exists_1",
		"DROP TABLE IF EXISTS drop_if_exists_2",
		"CREATE TABLE drop_if_exists_1(id INT PRIMARY KEY)",
		"CREATE TABLE drop_if_exists_2(id INT PRIMARY KEY)",
	}
	for _, s := range sqls {
		if _, err := db.Exec(s); err != nil {
			return fmt.Errorf("执行 %q 失败: %w", s, err)
		}
	}
	return nil
}

func executeBugSQL(ctx context.Context, db *sql.DB) error {
	if err := resetTable(db); err != nil {
		return err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	var hits atomic.Int32
	stopWorkers := startDropWorkers(ctx, db, &hits)

	if err := runSession1(ctx, conn); err != nil {
		stopWorkers()
		return err
	}

	stopWorkers()
	reportHits(hits.Load())
	return nil
}

func resetTable(db *sql.DB) error {
	if _, err := db.Exec("DROP TABLE IF EXISTS drop_if_exists_1"); err != nil {
		return err
	}
	if _, err := db.Exec("CREATE TABLE drop_if_exists_1(id INT PRIMARY KEY)"); err != nil {
		return err
	}
	return nil
}

func startDropWorkers(ctx context.Context, db *sql.DB, hits *atomic.Int32) func() {
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < dropWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS drop_if_exists_1"); err == nil {
					hits.Add(1)
				}
			}
		}()
	}
	return func() {
		close(stop)
		wg.Wait()
	}
}

func runSession1(ctx context.Context, conn *sql.Conn) error {
	logInfo("session1", "LOCK TABLES ...")
	if _, err := conn.ExecContext(ctx, "LOCK TABLES drop_if_exists_1 WRITE"); err != nil {
		return fmt.Errorf("session1 LOCK 失败: %w", err)
	}

	logInfo("session1", "DROP TABLE IF EXISTS drop_if_exists_1 ...")
	if _, err := conn.ExecContext(ctx, "DROP TABLE IF EXISTS drop_if_exists_1"); err != nil {
		conn.ExecContext(ctx, "UNLOCK TABLES")
		return fmt.Errorf("session1 DROP 失败: %w", err)
	}
	logInfo("session1", "DROP 完成，等待 MDL 窗口")

	time.Sleep(200 * time.Millisecond)

	logInfo("session1", "UNLOCK TABLES ...")
	conn.ExecContext(ctx, "UNLOCK TABLES")
	logInfo("session1", "UNLOCK 完成")
	return nil
}

func reportHits(hits int32) {
	if hits > 0 {
		logWarn("runner", "本轮有 %d 次并发 DROP 成功执行", hits)
	}
}

func monitorSlave(ctx context.Context, wg *sync.WaitGroup, name string, db *sql.DB) {
	defer wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkProcessList(name, db)
			checkSlaveStatus(name, db)
		}
	}
}

func checkProcessList(name string, db *sql.DB) {
	rows, err := db.Query("SHOW PROCESSLIST")
	if err != nil {
		return
	}
	defer rows.Close()

	cols, _ := rows.Columns()
	vals := make([]interface{}, len(cols))
	ptrs := make([]interface{}, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	type Process struct {
		id    string
		user  string
		time  string
		state string
		info  string
	}

	var deadlockProcesses []Process
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			continue
		}

		p := Process{}
		for i, col := range cols {
			s := fmt.Sprintf("%v", vals[i])
			switch col {
			case "Id":
				p.id = s
			case "User":
				p.user = s
			case "Time":
				p.time = s
			case "State":
				p.state = s
			case "Info":
				p.info = s
			}
		}

		// 只关注 system user（复制线程）
		if p.user != "system user" {
			continue
		}

		// 跳过正常的 IO 线程状态
		lower := strings.ToLower(p.state)
		if strings.Contains(lower, "waiting for master to send event") ||
			strings.Contains(lower, "reading event from") {
			continue
		}

		// 记录所有可能卡住的 SQL 线程/worker 线程
		// 如果 Time > 1 秒，或者状态异常，都记录
		timeInt := 0
		fmt.Sscanf(p.time, "%d", &timeInt)
		if timeInt >= 1 ||
			strings.Contains(lower, "checking permissions") ||
			strings.Contains(lower, "query end") ||
			strings.Contains(lower, "waiting for") {
			deadlockProcesses = append(deadlockProcesses, p)
		}
	}

	if len(deadlockProcesses) > 0 {
		fmt.Printf("\n")
		fmt.Printf("╔═══════════════════════════════════════════════════════════════╗\n")
		fmt.Printf("║  [%s] 🔥 检测到死锁特征！                                  ║\n", name)
		fmt.Printf("╚═══════════════════════════════════════════════════════════════╝\n")
		for _, p := range deadlockProcesses {
			fmt.Printf("  Id=%-4s Time=%-6ss State=%s\n", p.id, p.time, p.state)
			if p.info != "" && p.info != "<nil>" {
				maxLen := 80
				if len(p.info) > maxLen {
					p.info = p.info[:maxLen] + "..."
				}
				fmt.Printf("    Info: %s\n", p.info)
			}
		}
		fmt.Printf("\n")
	}
}

func checkSlaveStatus(name string, db *sql.DB) {
	rows, err := db.Query("SHOW SLAVE STATUS")
	if err != nil {
		logWarn(name, "查询 SLAVE STATUS 失败: %v", err)
		return
	}
	defer rows.Close()

	cols, _ := rows.Columns()
	vals := make([]interface{}, len(cols))
	ptrs := make([]interface{}, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			continue
		}
		reportSlaveRow(name, cols, vals)
	}
}

func reportSlaveRow(name string, cols []string, vals []interface{}) {
	for i, col := range cols {
		s := valToString(vals[i])
		if s == "" {
			continue
		}
		switch col {
		case "Slave_SQL_Running_State":
			lower := strings.ToLower(s)
			// 跳过正常状态
			if strings.Contains(lower, "waiting for more updates") ||
				strings.Contains(lower, "reading event from") {
				continue
			}
			// 只报告异常状态
			if strings.Contains(lower, "wait") || strings.Contains(lower, "lock") {
				logWarn(name, "SQL 线程状态: %s", s)
			}
		case "Last_SQL_Error":
			logWarn(name, "SQL 错误: %s", s)
		case "Seconds_Behind_Master":
			if s != "0" {
				logWarn(name, "延迟: %s 秒", s)
			}
		}
	}
}

func valToString(v interface{}) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case []byte:
		if len(val) == 0 {
			return ""
		}
		return string(val)
	case string:
		return val
	default:
		s := fmt.Sprintf("%v", v)
		if s == "<nil>" {
			return ""
		}
		return s
	}
}

func logInfo(area, format string, args ...interface{}) {
	printLog("INFO", area, format, args...)
}

func logWarn(area, format string, args ...interface{}) {
	printLog("WARN", area, format, args...)
}

func logError(area, format string, args ...interface{}) {
	printLog("ERRO", area, format, args...)
}

func printLog(level, area, format string, args ...interface{}) {
	timestamp := time.Now().Format("15:04:05.000")
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s [%s] %-4s %s\n", timestamp, area, level, msg)
}
