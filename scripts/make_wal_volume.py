#!/usr/bin/env python3
"""造一个带 -wal/-shm 残留的旧卷后强制退出 (不 checkpoint).

独立进程 + os._exit: 模拟进程被 SIGKILL, 卷上保留
cache.db / cache.db-wal / cache.db-shm 三个文件, 供以下测试使用:
  - selftest_startup.py 的只读卷场景与可写旧卷启动场景
  - scripts/seed_wal_db.py 的 Docker 只读卷复现场景 (同法, 但走 app.main.SCHEMA)

用法: python3 make_wal_volume.py /path/to/cache.db
仅依赖标准库, 可在 -I 隔离模式下运行。
"""
import os
import sqlite3
import sys

SCHEMA_SQL = """
CREATE TABLE artifacts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key  TEXT    NOT NULL,
    content    BLOB    NOT NULL,
    valid      INTEGER NOT NULL DEFAULT 1,
    created_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX idx_artifacts_key_valid_id
    ON artifacts (cache_key, valid, id DESC);
CREATE TABLE artifact_deps (
    artifact_id INTEGER NOT NULL REFERENCES artifacts (id),
    dep_id      INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, dep_id)
);
CREATE INDEX idx_deps_dep_id ON artifact_deps (dep_id);
CREATE TABLE schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def main() -> None:
    path = sys.argv[1]
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA_SQL)
    conn.execute(
        "INSERT INTO schema_meta(key, value) VALUES('schema_version', '1') "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )
    conn.execute(
        "INSERT INTO artifacts (cache_key, content, valid) "
        "VALUES ('seed-key', X'0102', 1)"
    )
    holder = sqlite3.connect(path)
    holder.execute("SELECT 1")
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
