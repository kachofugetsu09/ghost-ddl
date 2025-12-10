#!/usr/bin/env python3
"""
分析 MySQL binlog，查找相同 last_committed 的 DROP TABLE 语句
这是 MySQL 5.7 并行复制死锁 bug 的关键特征
"""
import re
import sys

def analyze_binlog(binlog_file):
    results = []
    last_committed = None
    sequence_number = None

    print(f"正在分析 {binlog_file}...")
    
    with open(binlog_file, 'r', encoding='utf-8', errors='ignore') as f:
        for line in f:
            # 提取 last_committed 和 sequence_number
            m = re.search(r'last_committed=(\d+).*sequence_number=(\d+)', line)
            if m:
                last_committed = m.group(1)
                sequence_number = m.group(2)
            
            # 查找 DROP TABLE 语句
            if 'DROP TABLE' in line and 'drop_if_exists_1' in line:
                results.append((last_committed, sequence_number, line.strip()))

    print(f"\n总共找到 {len(results)} 个 DROP TABLE 语句\n")

    # 显示最后 20 个
    print("=== 最后 20 个 DROP 的 last_committed 和 sequence_number ===")
    for lc, sn, line in results[-20:]:
        print(f"lc={lc:6s} sn={sn:6s}")

    # 查找相同 last_committed 的连续 DROP
    print("\n=== 查找相同 last_committed 的连续 DROP（bug 特征）===")
    found = False
    for i in range(len(results)-1):
        if results[i][0] == results[i+1][0]:
            print(f"\n🔥 找到 bug 特征！last_committed={results[i][0]}:")
            print(f"  sequence_number={results[i][1]}: {results[i][2][:80]}")
            print(f"  sequence_number={results[i+1][1]}: {results[i+1][2][:80]}")
            print("\n这两个 DROP 会被从库并行执行，导致死锁！")
            found = True
            break
    
    if not found:
        print("✅ 未找到相同 last_committed 的连续 DROP（正常情况）")

if __name__ == '__main__':
    binlog_file = 'binlog_parsed.txt'
    if len(sys.argv) > 1:
        binlog_file = sys.argv[1]
    
    try:
        analyze_binlog(binlog_file)
    except FileNotFoundError:
        print(f"错误: 找不到文件 {binlog_file}")
        print("用法: python3 analyze_binlog.py [binlog_parsed.txt]")
        sys.exit(1)

