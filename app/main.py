"""CI 构建缓存 API.

数据模型:
  artifacts      一件制品: 编号、缓存键、内容、是否有效
  artifact_deps  制品实际用到的依赖制品编号 (artifact_id 依赖 dep_id)
  schema_meta    库结构版本/建库写入探针, 也是结构完备性检查的一部分

失效传播:
  撤回制品 X 时, 用递归 CTE 找出所有直接或间接依赖 X 的制品, 同事务一并置为无效.
  上传时若引用的依赖已失效(或不存在), 拒绝入库并返回 409 与失效编号.

并发:
  SQLite WAL 模式: 读不阻塞写, 写不阻塞读, 撤回期间无关缓存键的查询照常完成.
  上传与撤回都用 BEGIN IMMEDIATE 包住"检查/计算 + 写入", 二者串行化,
  不会出现"检查时依赖有效、入库后依赖已被撤回"的漏网制品:
  要么撤回先提交(上传看到失效, 拒绝), 要么上传先提交(撤回的递归闭包把它一并失效).

多进程共享一卷的启动流程 (lifespan 内完成, 未就绪不接流量):
  1. 数据目录可写性探针: 只读卷立即报告原因并退出, 不带着半残状态启动.
  2. flock 独占锁串行化建库: 同时启动的进程只有一个执行 WAL 切换/DDL,
     其余在锁上等待, 不再并发争抢写锁而报 database is locked.
     建库进程中途退出时, flock 随进程死亡自动释放, 下一个进程拿到锁后
     重跑同一套幂等 DDL, 在原卷上接续建库.
  3. 库结构完备性校验: 表、索引齐全且 WAL 模式确认后才置 READY.
     滚动启动的新进程若发现结构已齐备, 只做只读校验即可就绪,
     不需要发起写事务, 因此旧进程的写事务提交前也能读到已提交制品.
"""

import base64
import binascii
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logger = logging.getLogger("cache")

DB_PATH = os.environ.get("CACHE_DB_PATH", "/data/cache.db")
# 建库协调锁与可写性探针都放在数据目录, 随卷走, 跨容器互斥
LOCK_FILENAME = ".cache.init.lock"
WRITE_PROBE_FILENAME = ".cache.write-probe"
SCHEMA_VERSION = "1"

SCHEMA = """
CREATE TABLE IF NOT EXISTS artifacts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key  TEXT    NOT NULL,
    content    BLOB    NOT NULL,
    valid      INTEGER NOT NULL DEFAULT 1,
    created_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
-- 按键取缓存只走该索引, 无需扫描无关制品
CREATE INDEX IF NOT EXISTS idx_artifacts_key_valid_id
    ON artifacts (cache_key, valid, id DESC);

CREATE TABLE IF NOT EXISTS artifact_deps (
    artifact_id INTEGER NOT NULL REFERENCES artifacts (id),
    dep_id      INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, dep_id)
);
-- 撤回时按"谁依赖了我"反查
CREATE INDEX IF NOT EXISTS idx_deps_dep_id ON artifact_deps (dep_id);

-- 结构版本表; 首条记录的写入同时充当"本进程确实能写这个库"的探针
CREATE TABLE IF NOT EXISTS schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

REQUIRED_TABLES = {"artifacts", "artifact_deps", "schema_meta"}
REQUIRED_INDEXES = {"idx_artifacts_key_valid_id", "idx_deps_dep_id"}


class DatabaseUnavailable(RuntimeError):
    """共享库不可用 (只读、WAL 无法启用、结构不完整等), 进程不应带故障服务."""


def _db_dir() -> str:
    return os.path.dirname(DB_PATH) or "."


def _assert_dir_writable(data_dir: str) -> None:
    """在数据目录里做一次 create/write/fsync/unlink, 只读卷在此当场暴露.

    纯文件系统操作, 不碰 SQLite, 因此不会和其他进程的写事务互相阻塞.
    探针带进程号+随机后缀: 多个进程并发探测时不会互相 unlink 对方的文件.
    """
    probe = os.path.join(
        data_dir, f"{WRITE_PROBE_FILENAME}.{os.getpid()}.{os.urandom(4).hex()}"
    )
    try:
        fd = os.open(probe, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, b"ok")
            os.fsync(fd)
        finally:
            os.close(fd)
        os.unlink(probe)
    except OSError as exc:
        raise DatabaseUnavailable(
            f"数据目录 {data_dir} 只读或不可写, 拒绝启动只读卷: {exc}"
        ) from exc


def _open_raw_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _enable_wal(conn: sqlite3.Connection) -> None:
    """切换/确认 WAL, 并检查 pragma 的真实返回值.

    注意: 只读或抢锁失败时该 pragma 不一定抛异常, 而是返回当前实际模式,
    旧代码忽略返回值会静默跑在 rollback journal 上, 必须显式核对.
    """
    mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
    if str(mode).lower() != "wal":
        raise DatabaseUnavailable(
            f"共享库无法进入 WAL 模式 (实际 journal_mode={mode!r}), 拒绝启动"
        )
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _verify_schema(conn: sqlite3.Connection) -> None:
    tables = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    indexes = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type='index' AND name NOT LIKE 'sqlite_%'"
        )
    }
    missing_tables = sorted(REQUIRED_TABLES - tables)
    missing_indexes = sorted(REQUIRED_INDEXES - indexes)
    if missing_tables or missing_indexes:
        raise DatabaseUnavailable(
            "共享库结构不完整, "
            f"缺表 {missing_tables}, 缺索引 {missing_indexes}"
        )


def init_database() -> None:
    """共享卷启动协调: 可写探针 -> flock 串行建库 -> 完备性校验.

    建库者中途退出时 flock 随进程释放, 后来者重跑本函数:
    DDL 全部 IF NOT EXISTS, schema_meta 用 UPSERT, 天然幂等可接续.
    """
    data_dir = _db_dir()
    try:
        os.makedirs(data_dir, exist_ok=True)
    except OSError as exc:
        raise DatabaseUnavailable(
            f"无法创建数据目录 {data_dir}, 拒绝启动: {exc}"
        ) from exc

    _assert_dir_writable(data_dir)

    lock_path = os.path.join(data_dir, LOCK_FILENAME)
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        import fcntl

        # 阻塞等待: 建库进行中时, 后来的进程在此排队, 不并发碰 DDL/WAL 切换
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        logger.info("获得建库锁 %s, 开始检查共享库 %s", lock_path, DB_PATH)

        conn = _open_raw_conn()
        try:
            _enable_wal(conn)
            # 先只读看一眼: 结构已齐备 (滚动启动/后来者) 就不再发起任何写事务,
            # 这样旧进程正在提交中的写事务不会阻塞新进程就绪和读请求.
            try:
                _verify_schema(conn)
                schema_ready = True
            except DatabaseUnavailable:
                schema_ready = False

            if not schema_ready:
                logger.warning("共享库结构缺失, 本进程承担(接续)建库: %s", DB_PATH)
                conn.executescript(SCHEMA)
                # 建库写入探针: 能提交这条记录, 说明库确实可写且 WAL 工作正常
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT INTO schema_meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (SCHEMA_VERSION,),
                )
                conn.execute("COMMIT")
                _verify_schema(conn)
                logger.info("共享库建库/接续完成: %s", DB_PATH)
        finally:
            conn.close()
    finally:
        os.close(lock_fd)  # flock 随 fd 关闭释放; 进程异常退出时内核同样释放


def connect() -> sqlite3.Connection:
    """请求级连接: 每次都确认 WAL, 防止 journal 模式被外部悄悄改回."""
    conn = _open_raw_conn()
    try:
        _enable_wal(conn)
    except DatabaseUnavailable:
        conn.close()
        raise
    return conn


_ready = False


@asynccontextmanager
async def lifespan(_: FastAPI):
    global _ready
    try:
        init_database()
        # 脱离建库锁再独立复核一次: 每个进程都亲自证明库可用才接流量
        conn = connect()
        try:
            _verify_schema(conn)
            conn.execute("SELECT value FROM schema_meta LIMIT 1").fetchone()
        finally:
            conn.close()
    except DatabaseUnavailable:
        logger.error("启动失败: 共享库不可用, 进程退出", exc_info=True)
        raise
    _ready = True
    logger.info("cache database ready: %s", DB_PATH)
    try:
        yield
    finally:
        _ready = False


app = FastAPI(title="CI Build Cache API", lifespan=lifespan)


@app.exception_handler(DatabaseUnavailable)
async def _database_unavailable_handler(_: Request, exc: DatabaseUnavailable):
    return JSONResponse(
        status_code=503,
        content={"error": "database_unavailable", "reason": str(exc)},
    )


@app.exception_handler(sqlite3.OperationalError)
async def _sqlite_operational_handler(_: Request, exc: sqlite3.OperationalError):
    # 运行期卷被重新挂成只读等情况: 明确报告原因, 不再返回无信息的 500
    return JSONResponse(
        status_code=503,
        content={"error": "database_unavailable", "reason": str(exc)},
    )


class UploadRequest(BaseModel):
    cache_key: str = Field(min_length=1)
    content_b64: str  # 制品内容, base64 编码
    dependencies: List[int] = []  # 实际用到的依赖制品编号


class UploadResponse(BaseModel):
    id: int
    cache_key: str
    dependencies: List[int]


@app.post("/artifacts", response_model=UploadResponse, status_code=201)
def upload_artifact(req: UploadRequest):
    """流水线上传缓存: 键 + 内容 + 实际用到的依赖制品编号, 返回新编号."""
    try:
        content = base64.b64decode(req.content_b64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(422, "content_b64 is not valid base64")

    deps = sorted(set(req.dependencies))
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        unknown, invalid = [], []
        for dep in deps:
            row = conn.execute(
                "SELECT valid FROM artifacts WHERE id = ?", (dep,)
            ).fetchone()
            if row is None:
                unknown.append(dep)
            elif row["valid"] == 0:
                invalid.append(dep)
        if unknown or invalid:
            conn.execute("ROLLBACK")
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "dependencies_unusable",
                    "invalid_dependencies": invalid,
                    "unknown_dependencies": unknown,
                },
            )
        cur = conn.execute(
            "INSERT INTO artifacts (cache_key, content, valid) VALUES (?, ?, 1)",
            (req.cache_key, content),
        )
        artifact_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO artifact_deps (artifact_id, dep_id) VALUES (?, ?)",
            [(artifact_id, d) for d in deps],
        )
        conn.execute("COMMIT")
        return UploadResponse(id=artifact_id, cache_key=req.cache_key, dependencies=deps)
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.post("/artifacts/{artifact_id}/revoke")
def revoke_artifact(artifact_id: int):
    """按编号撤回制品: 它和直接或间接依赖它的制品一并失效."""
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT valid FROM artifacts WHERE id = ?", (artifact_id,)
        ).fetchone()
        if row is None:
            conn.execute("ROLLBACK")
            raise HTTPException(404, f"artifact {artifact_id} not found")
        conn.execute(
            """
            WITH RECURSIVE doomed(id) AS (
                SELECT ?
                UNION
                SELECT d.artifact_id
                FROM artifact_deps d
                JOIN doomed x ON d.dep_id = x.id
            )
            UPDATE artifacts SET valid = 0
            WHERE valid = 1 AND id IN (SELECT id FROM doomed)
            """,
            (artifact_id,),
        )
        # CTE 前缀的 UPDATE 在 sqlite3 里 rowcount 不可靠, 用 changes() 取实际失效数
        invalidated = conn.execute("SELECT changes()").fetchone()[0]
        conn.execute("COMMIT")
        return {"revoked": artifact_id, "invalidated": invalidated}
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.get("/cache/{cache_key:path}")
def get_cache(cache_key: str):
    """按键取缓存: 返回最新可用制品的编号和内容; 没有则未命中, 供流水线重建."""
    conn = connect()
    try:
        row = conn.execute(
            "SELECT id, content FROM artifacts "
            "WHERE cache_key = ? AND valid = 1 ORDER BY id DESC LIMIT 1",
            (cache_key,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return {"hit": False, "cache_key": cache_key}
    return {
        "hit": True,
        "cache_key": cache_key,
        "artifact_id": row["id"],
        "content_b64": base64.b64encode(row["content"]).decode("ascii"),
    }


@app.get("/healthz")
def healthz():
    """真正访问共享库: 库不可用时返回 503, 编排系统不会把流量导进来."""
    if not _ready:
        raise HTTPException(503, "database not ready")
    conn = None
    try:
        conn = connect()
        conn.execute("SELECT 1 FROM artifacts LIMIT 1").fetchone()
        conn.execute("SELECT value FROM schema_meta LIMIT 1").fetchone()
    except sqlite3.Error as exc:
        raise HTTPException(503, f"database unavailable: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return {"status": "ok"}
