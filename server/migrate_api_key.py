#!/usr/bin/env python3
"""API key 安全迁移脚本

用途：把指定服务器的旧明文 api_key 替换为新的哈希格式，
     并打印新生成的明文 key（只此一次）。

使用场景：
  - 旧服务器已用明文 key 注册，想升级到哈希存储
  - 怀疑 key 泄露，想轮换 key

用法：
  python3 migrate_api_key.py <db_path> <server_id>

示例：
  python3 migrate_api_key.py data/mc_analyzer.db e4b5a4d2-5c6

执行后：
  1. 数据库里该 server 的 api_key 变为 "sha256:<hex>"
  2. 终端打印新明文 key，需要更新到 Agent 的 config.yml
  3. 重启 Agent
"""

import sys
import sqlite3
import hashlib
import secrets


def main():
    if len(sys.argv) != 3:
        print(f"用法: python3 {sys.argv[0]} <db_path> <server_id>")
        print(f"示例: python3 {sys.argv[0]} data/mc_analyzer.db e4b5a4d2-5c6")
        sys.exit(1)

    db_path = sys.argv[1]
    server_id = sys.argv[2]

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    row = conn.execute(
        "SELECT id, name, api_key FROM servers WHERE id = ?",
        (server_id,),
    ).fetchone()

    if row is None:
        print(f"错误: 找不到 server_id={server_id}")
        sys.exit(1)

    print(f"服务器: {row['name']} ({row['id']})")
    current = row["api_key"]
    if current.startswith("sha256:"):
        print("该服务器已经是哈希格式，将生成新 key 覆盖。")

    # 生成新 key
    new_key = secrets.token_urlsafe(32)
    new_hash = "sha256:" + hashlib.sha256(new_key.encode()).hexdigest()

    conn.execute(
        "UPDATE servers SET api_key = ? WHERE id = ?",
        (new_hash, server_id),
    )
    conn.commit()
    conn.close()

    print()
    print("=" * 60)
    print("新 API key（只显示这一次，请立即保存）:")
    print(new_key)
    print("=" * 60)
    print()
    print("下一步：")
    print(f"  1. 把新 key 写入 Agent 的 config.yml (server_id={server_id})")
    print("  2. 重启 Agent")
    print("  3. 确认 Agent 日志显示 '上传成功'")


if __name__ == "__main__":
    main()
