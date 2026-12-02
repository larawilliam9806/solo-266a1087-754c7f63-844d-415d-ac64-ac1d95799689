#!/usr/bin/env python3
"""启动流程自测: 并发首启 / 建库中断接续 / 只读旧卷拒绝 / 旧卷滚动启动.

只依赖标准库, 直接用 uvicorn 子进程模拟 Docker Compose 里的多个 API 进程
(同一 CACHE_DB_PATH == 同一个共享卷). 需要环境里有 fastapi/uvicorn:

    PYTHONPATH=/tmp/pylibs python3 -I selftest_startup.py

覆盖任务要求的四个场景:
  1. 并发首启: N 个进程同时挂空卷启动, 全部健康就绪, 任意实例可写可读,
     库最终为 WAL 模式, 表和索引齐备.
  2. 建库中断接续: 建库进程在只建出部分表时被 SIGKILL, 随后新进程
     在同一卷上接续启动成功, 结构补齐, 数据无损.
  3. 只读旧卷: 卷上带 -wal/-shm 残留且目录只读, 进程报告原因并退出,
     不出现"健康检查正常但上传 500".
  4. 旧卷滚动启动: 新进程在旧进程未提交的写事务进行中即可读到已提交制品,
     并沿用旧库的编号序列、依赖与撤回状态.
"""
import base64
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.abspath(__file__))
# 依赖 (fastapi/uvicorn) 不在系统环境时, 经 CACHE_TEST_PYLIBS 显式注入目录
_EXTRA_LIBS = os.environ.get("CACHE_TEST_PYLIBS")
if _EXTRA_LIBS and os.path.isdir(_EXTRA_LIBS):
    import site
    site.addsitedir(_EXTRA_LIBS)
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

FAILED = []
PORT = 8100


def note(cond, name, extra=""):
    print(("PASS" if cond else "FAIL"), "-", name, extra)
    if not cond:
        FAILED.append(name)


def b64(s):
    return base64.b64encode(s.encode()).decode()


def http(method, url, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")
    except urllib.error.URLError:
        return 0, {}


def wait_port(port, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st, _ = http("GET", f"http://127.0.0.1:{port}/healthz", timeout=2)
        if st == 200:
            return True
        time.sleep(0.2)
    return False


def spawn_server(db_path, port, wait=False, env_extra=None):
    env = os.environ.copy()
    env["CACHE_DB_PATH"] = db_path
    env["PYTHONUNBUFFERED"] = "1"
    # 受控 cwd=REPO_ROOT, 无植入数据; 经 PYTHONPATH 注入依赖目录与仓库根
    path_parts = [REPO_ROOT]
    if _EXTRA_LIBS:
        env["CACHE_TEST_PYLIBS"] = _EXTRA_LIBS
        path_parts.append(_EXTRA_LIBS)
    env["PYTHONPATH"] = os.pathsep.join(path_parts)
    if env_extra:
        env.update(env_extra)
    log = tempfile.SpooledTemporaryFile(mode="w+b")
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn",
            "app.main:app", "--host", "127.0.0.1", "--port", str(port),
        ],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    proc._log = log
    if wait:
        if not wait_port(port):
            proc._log.seek(0)
            raise AssertionError(
                f"server on :{port} not ready\n{proc._log.read().decode(errors='replace')}"
            )
    return proc


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    proc._log.close()


def log_text(proc):
    proc._log.seek(0)
    return proc._log.read().decode(errors="replace")


def assert_wal_and_schema(db_path):
    conn = sqlite3.connect(db_path, timeout=10)
    try:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
        tables = {
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        indexes = {
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master "
                "WHERE type='index' AND name NOT LIKE 'sqlite_%'"
            )
        }
        ver = conn.execute(
            "SELECT value FROM schema_meta WHERE key='schema_version'"
        ).fetchone()
    finally:
        conn.close()
    return mode, tables, indexes, ver


def make_wal_volume(db_path):
    """造一个带 -wal/-shm 残留的旧卷 (模拟进程被杀, 未做 checkpoint).

    Python 正常关闭最后一个连接时 SQLite 会 checkpoint 并删掉 sidecar,
    因此在独立子进程里建库后用 os._exit 强制退出, 与 seed_wal_db.py 同法.
    """
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    helper = os.path.join(REPO_ROOT, "scripts", "make_wal_volume.py")
    subprocess.run([sys.executable, "-I", helper, db_path], check=True)
    sidecars = [db_path + "-wal", db_path + "-shm"]
    return all(os.path.exists(p) for p in sidecars), sidecars


# ---------------------------------------------------------------- 场景 1
def test_concurrent_cold_start(workdir):
    global PORT
    print("\n=== 场景 1: 并发首启 (空卷, 3 进程同时启动) ===")
    data = os.path.join(workdir, "cold", "data")
    os.makedirs(data)
    db = os.path.join(data, "cache.db")
    ports = [PORT, PORT + 1, PORT + 2]
    PORT += 3

    procs = [spawn_server(db, p) for p in ports]
    try:
        ready = all(wait_port(p) for p in ports)
        note(ready, "3 个并发进程全部通过健康检查就绪",
             f"ports={ports}")

        mode, tables, indexes, ver = assert_wal_and_schema(db)
        note(mode == "wal", "共享库最终处于 WAL 模式", f"-> {mode}")
        note({"artifacts", "artifact_deps", "schema_meta"} <= tables,
             "业务表与 meta 表齐备", f"-> {sorted(tables)}")
        note({"idx_artifacts_key_valid_id", "idx_deps_dep_id"} <= indexes,
             "两个业务索引齐备", f"-> {sorted(indexes)}")
        note(ver is not None and ver[0] == "1",
             "schema_meta 建库写入探针已提交", f"-> {ver}")

        # 每个实例都要能处理写请求 (旧问题里非建库者上传会 500)
        ok = True
        for i, p in enumerate(ports):
            st, r = http("POST", f"http://127.0.0.1:{p}/artifacts",
                         {"cache_key": f"k{i}", "content_b64": b64(f"v{i}"),
                          "dependencies": []})
            ok = ok and st == 201 and r["id"] == i + 1
        note(ok, "三个实例均可上传, 编号连续 (共享同一序列)", "")

        # 任一实例写入, 其余实例立即可见 (WAL 读已提交)
        st, r = http("POST", f"http://127.0.0.1:{ports[0]}/artifacts",
                     {"cache_key": "shared", "content_b64": b64("x"),
                      "dependencies": []})
        new_id = r["id"]
        visible = all(
            http("GET", f"http://127.0.0.1:{p}/cache/shared")[1].get("artifact_id") == new_id
            for p in ports[1:]
        )
        note(st == 201 and visible, "一个实例的提交对其余实例立即可见", "")

        st, r = http("GET", f"http://127.0.0.1:{ports[1]}/healthz")
        note(st == 200 and r.get("status") == "ok", "健康检查真实访问共享库", f"-> {r}")
    finally:
        for p in procs:
            stop_server(p)


# ---------------------------------------------------------------- 场景 2
def test_interrupted_init(workdir):
    global PORT
    print("\n=== 场景 2: 建库进程中途退出, 其他进程在原卷接续 ===")
    data = os.path.join(workdir, "interrupt", "data")
    os.makedirs(data)
    db = os.path.join(data, "cache.db")
    port_a, port_b = PORT, PORT + 1
    PORT += 2

    # 先手工造一个"建到一半"的库: 只有 artifacts 表, 没有索引/第二张表/meta 表
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE artifacts ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, cache_key TEXT NOT NULL, "
        "content BLOB NOT NULL, valid INTEGER NOT NULL DEFAULT 1, "
        "created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))"
    )
    conn.execute(
        "INSERT INTO artifacts (cache_key, content, valid) "
        "VALUES ('partial', X'aa', 1)"
    )
    conn.close()

    # 模拟建库者在此时被 SIGKILL: 留下锁文件与半残库
    open(os.path.join(data, ".cache.init.lock"), "w").close()
    victim = spawn_server(db, port_a)
    time.sleep(1.0)
    os.kill(victim.pid, signal.SIGKILL)
    victim.wait(timeout=10)
    note(victim.returncode != 0, "建库进程被 SIGKILL 后确已退出",
         f"rc={victim.returncode}")

    # 新进程在同一卷启动: flock 随死亡进程释放, 幂等 DDL 接续建库
    follower = spawn_server(db, port_b, wait=True)
    try:
        mode, tables, indexes, ver = assert_wal_and_schema(db)
        note(mode == "wal", "接续后仍是 WAL 模式", f"-> {mode}")
        note({"artifacts", "artifact_deps", "schema_meta"} <= tables,
             "接续进程补齐了缺失的表", f"-> {sorted(tables)}")
        note({"idx_artifacts_key_valid_id", "idx_deps_dep_id"} <= indexes,
             "接续进程补齐了缺失的索引", f"-> {sorted(indexes)}")
        note(ver is not None, "schema_meta 写入探针补提交成功", f"-> {ver}")

        st, r = http("GET", f"http://127.0.0.1:{port_b}/cache/partial")
        note(st == 200 and r.get("hit") is True and r.get("artifact_id") == 1,
             "中断前已提交的制品无损保留", f"-> {r}")

        st, r = http("POST", f"http://127.0.0.1:{port_b}/artifacts",
                     {"cache_key": "after", "content_b64": b64("z"),
                      "dependencies": [1]})
        note(st == 201 and r["id"] == 2,
             "接续后可正常上传且编号沿用旧序列 (新行 id=2)", f"-> {st} {r}")
    finally:
        stop_server(follower)


# ---------------------------------------------------------------- 场景 3
def test_readonly_volume(workdir):
    global PORT
    print("\n=== 场景 3: 只读旧卷 (带 WAL/SHM 残留) 必须报告原因并停止 ===")
    if os.geteuid() == 0:
        note(True, "root 会绕过文件权限, 只读场景跳过 (容器内以非 root 运行时同样生效)",
             "SKIP")
        return
    data = os.path.join(workdir, "readonly", "data")
    db = os.path.join(data, "cache.db")
    port = PORT
    PORT += 1

    left, sidecars = make_wal_volume(db)
    note(left, "旧卷上保留了 -wal/-shm 残留文件", f"-> {sidecars}")

    os.chmod(data, 0o555)
    for name in os.listdir(data):
        os.chmod(os.path.join(data, name), 0o444)
    try:
        proc = spawn_server(db, port)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and proc.poll() is None:
                time.sleep(0.2)
            exited = proc.poll() is not None and proc.returncode != 0
            note(exited, "只读卷上进程主动退出 (未进入服务状态)",
                 f"rc={proc.returncode}")
            text = log_text(proc)
            reason = ("只读或不可写" in text or "read-only" in text.lower()
                      or "只读" in text)
            note(reason, "退出日志明确报告只读原因",
                 f"-> {text.strip().splitlines()[-1] if text.strip() else ''}")
            st, _ = http("GET", f"http://127.0.0.1:{port}/healthz", timeout=3)
            note(st != 200, "健康检查不会变绿 (杜绝假健康)", f"-> http {st}")
        finally:
            if proc.poll() is None:
                stop_server(proc)
    finally:
        # 恢复权限以便临时目录可清理
        os.chmod(data, 0o755)
        for name in os.listdir(data):
            os.chmod(os.path.join(data, name), 0o644)


# ---------------------------------------------------------------- 场景 4
def test_rolling_start(workdir):
    global PORT
    print("\n=== 场景 4: 旧卷滚动启动 (读已提交 / 编号 / 依赖 / 撤回状态) ===")
    data = os.path.join(workdir, "rolling", "data")
    db = os.path.join(data, "cache.db")
    port_old, port_new = PORT, PORT + 1
    PORT += 2

    old = spawn_server(db, port_old, wait=True)
    try:
        # 旧库写入: sdk(1) <- app(2); 另有 unrelated(3)
        _, sdk = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                      {"cache_key": "sdk", "content_b64": b64("v1"),
                       "dependencies": []})
        sdk_id = sdk["id"]
        _, app_r = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                        {"cache_key": "app", "content_b64": b64("a1"),
                         "dependencies": [sdk_id]})
        app_id = app_r["id"]
        _, other = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                        {"cache_key": "unrelated", "content_b64": b64("u"),
                         "dependencies": []})
        other_id = other["id"]
        note([sdk_id, app_id, other_id] == [1, 2, 3],
             "旧库编号基线 1/2/3", f"-> {[sdk_id, app_id, other_id]}")

        # 旧进程开启一个写事务并挂住不提交 (模拟写事务提交前的滚动窗口)
        holder_env = os.environ.copy()
        holder_env["CACHE_DB_PATH"] = db
        holder = subprocess.Popen(
            [sys.executable, "-I", "-c",
             "import sqlite3,time; "
             "c=sqlite3.connect(__import__('os').environ['CACHE_DB_PATH']); "
             "c.execute('BEGIN IMMEDIATE'); "
             "c.execute(\"INSERT INTO artifacts(cache_key,content,valid) "
             "VALUES('uncommitted', X'ff', 1)\"); "
             "time.sleep(40)"],
            env=holder_env, cwd=REPO_ROOT,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        time.sleep(1.5)  # 等它拿到写锁
        try:
            t0 = time.monotonic()
            new = spawn_server(db, port_new, wait=True)
            elapsed = time.monotonic() - t0
            try:
                note(elapsed < 20,
                     "新进程未等旧进程写事务提交即就绪 (只读校验, 不抢写锁)",
                     f"{elapsed:.1f}s")

                # 已提交制品可读; 未提交行不可见 (WAL 读已提交)
                st, r = http("GET", f"http://127.0.0.1:{port_new}/cache/sdk")
                note(st == 200 and r.get("artifact_id") == 1,
                     "新进程读到旧进程已提交的制品", f"-> {r.get('artifact_id')}")
                st, r = http("GET", f"http://127.0.0.1:{port_new}/cache/uncommitted")
                note(st == 200 and r.get("hit") is False,
                     "旧进程未提交的写事务对新进程不可见", "")

                # 写请求在 busy_timeout 内排队: 旧事务回滚后自动抢到写锁成功,
                # 编号沿用旧库序列 (回滚行也消耗 AUTOINCREMENT, 故新号 > 3)
                import threading

                box = {}

                def do_upload():
                    box["result"] = http(
                        "POST", f"http://127.0.0.1:{port_new}/artifacts",
                        {"cache_key": "via-new", "content_b64": b64("n"),
                         "dependencies": []}, timeout=45,
                    )

                worker = threading.Thread(target=do_upload)
                worker.start()
                time.sleep(3)  # 确认上传正在排队, 而不是立刻失败
                note("result" not in box, "写请求在旧事务期间排队等待, 未立即报错", "")
                holder.terminate()  # 旧写事务回滚, 释放写锁
                holder.wait(timeout=10)
                worker.join(timeout=45)
                st, r = box["result"]
                note(st == 201 and r["id"] > other_id,
                     "锁释放后排队的上传成功, 编号沿用旧库序列且不重用回滚号",
                     f"-> {r}")
            finally:
                stop_server(new)
        finally:
            if holder.poll() is None:
                holder.terminate()
                holder.wait(timeout=10)

        # 撤回状态随卷继承: 旧库撤回 sdk, 重启后的新进程必须照原状态处理
        st, r = http("POST", f"http://127.0.0.1:{port_old}/artifacts/{sdk_id}/revoke")
        note(st == 200 and r.get("invalidated") >= 2,
             "旧库撤回 sdk 并级联失效 app", f"-> {r}")
    finally:
        stop_server(old)

    # 滚动重启: 旧进程全停, 新进程挂同一卷
    rolled = spawn_server(db, port_old, wait=True)
    try:
        st, r = http("GET", f"http://127.0.0.1:{port_old}/cache/sdk")
        note(st == 200 and r.get("hit") is False,
             "重启后撤回状态保持: sdk 未命中", "")
        st, r = http("GET", f"http://127.0.0.1:{port_old}/cache/app")
        note(r.get("hit") is False,
             "重启后级联失效状态保持: app 未命中", "")
        st, r = http("GET", f"http://127.0.0.1:{port_old}/cache/unrelated")
        note(r.get("hit") is True and r.get("artifact_id") == other_id,
             "未受牵连的 unrelated 仍命中且编号不变", f"-> {r}")

        # 依赖关系仍在: 引用已撤回编号 -> 409, 并正确区分 invalid/unknown
        st, r = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                     {"cache_key": "late", "content_b64": b64("x"),
                      "dependencies": [sdk_id]})
        note(st == 409 and r["detail"]["invalid_dependencies"] == [sdk_id],
             "重启后仍按原撤回状态拒收 (409 + 失效编号)", f"-> {r}")
        st, r = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                     {"cache_key": "late2", "content_b64": b64("x"),
                      "dependencies": [999999]})
        note(st == 409 and r["detail"]["unknown_dependencies"] == [999999],
             "不存在的依赖编号同样 409", f"-> {r}")

        # 编号继续单调递增, 不重用已被撤回或回滚消耗的号
        st, r = http("POST", f"http://127.0.0.1:{port_old}/artifacts",
                     {"cache_key": "sdk", "content_b64": b64("v2"),
                      "dependencies": []})
        note(st == 201 and r["id"] > other_id,
             "重启后新编号继续递增, 不重用撤回/回滚消耗过的旧号", f"-> {r}")

        mode, _, _, _ = assert_wal_and_schema(db)
        note(mode == "wal", "旧卷重启后确认 WAL 模式", f"-> {mode}")
    finally:
        stop_server(rolled)


def main():
    workdir = tempfile.mkdtemp(prefix="cache-startup-")
    print("工作目录:", workdir)
    try:
        test_concurrent_cold_start(workdir)
        test_interrupted_init(workdir)
        test_readonly_volume(workdir)
        test_rolling_start(workdir)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    print()
    if FAILED:
        print(f"{len(FAILED)} 项失败: {FAILED}")
        sys.exit(1)
    print("启动流程自测全部通过")


if __name__ == "__main__":
    main()
