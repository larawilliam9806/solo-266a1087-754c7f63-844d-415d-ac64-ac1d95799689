#!/usr/bin/env python3
"""在指定路径造一个带 WAL/SHM 残留的共享库, 然后不做清理直接退出.

正常关闭最后一个连接时, SQLite 会 checkpoint 并删除 -wal/-shm;
这里用 os._exit(0) 模拟进程被杀死, 让旧卷上保留三个文件:
  cache.db / cache.db-wal / cache.db-shm
供只读卷复现和旧卷启动测试使用.

用法: python3 seed_wal_db.py /data/cache.db
"""
import os
import sqlite3
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _REPO_ROOT)
from app.main import SCHEMA  # noqa: E402


def main() -> None:
    path = sys.argv[1]
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    conn.execute(
        "INSERT INTO schema_meta(key, value) VALUES('schema_version', '1') "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )
    conn.execute(
        "INSERT INTO artifacts (cache_key, content, valid) "
        "VALUES ('seed-key', X'0102', 1)"
    )
    # 再持一个连接, 保证 -wal/-shm 存在; 随后不关闭、不 checkpoint 直接退出
    holder = sqlite3.connect(path, timeout=30)
    holder.execute("SELECT 1")
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
