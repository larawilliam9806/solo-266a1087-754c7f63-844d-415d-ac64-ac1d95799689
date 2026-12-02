# CI 构建缓存 API

共用的 SDK 编错了, 值班员撤回一件制品后, 它和直接或间接依赖它的制品都不能再命中,
流水线取缓存未命中时自行重建, 撤回后迟到的上传若仍引用失效依赖会被拒收。

FastAPI + SQLite(WAL), Docker Compose 一键启动; 多个 API 进程共享同一个数据卷。

## 启动

单实例:

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000, 数据在 named volume cache-data 中
```

三实例共享一卷 (并发首启 / 滚动启动场景), 分别映射到宿主 8000 / 8002 / 8003:

```bash
docker compose -f docker-compose.yml -f docker-compose.cluster.yml up --build
# 任意实例的健康检查变绿后即可接流量; 三个实例写同一份库, 编号序列共享
curl -s http://127.0.0.1:8000/healthz
curl -s http://127.0.0.1:8002/healthz
```

只读旧卷复现 (seed 造带 `-wal`/`-shm` 残留的卷, `ro-api` 以 `:ro` 挂载,
应在启动阶段报告原因并退出, 健康检查永远不绿):

```bash
docker compose -f docker-compose.readonly.yml up --build
docker compose -f docker-compose.readonly.yml logs ro-api
# 日志含: DatabaseUnavailable: 数据目录 /data 只读或不可写, 拒绝启动只读卷 ...
```

本地不起 Docker 也可以跑:

```bash
pip install -r requirements.txt
CACHE_DB_PATH=./cache.db uvicorn app.main:app --port 8000
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/artifacts` | 上传缓存: `{cache_key, content_b64, dependencies:[编号...]}` → `201 {id}`；依赖已失效/不存在 → `409` 并列出 `invalid_dependencies` / `unknown_dependencies` |
| POST | `/artifacts/{id}/revoke` | 按编号撤回: 该制品及所有直接、间接依赖它的制品一并失效 |
| GET | `/cache/{cache_key}` | 按键取缓存: 命中返回最新可用制品 `{hit:true, artifact_id, content_b64}`；否则 `{hit:false}` 未命中, 流水线重建 |
| GET | `/healthz` | 健康检查: 真实访问共享库, 库未就绪/不可用返回 `503` |

制品内容一律 base64 编码传输, 服务端按 BLOB 存储。

### 常用请求示例

```bash
# 上传 (无依赖)
curl -sS -X POST http://127.0.0.1:8000/artifacts -H 'Content-Type: application/json' \
  -d '{"cache_key":"sdk-linux-x64","content_b64":"c2RrLXYx","dependencies":[]}'
# -> {"id":1,"cache_key":"sdk-linux-x64","dependencies":[]}

# 取缓存
curl -sS http://127.0.0.1:8000/cache/sdk-linux-x64

# 撤回 (级联失效)
curl -sS -X POST http://127.0.0.1:8000/artifacts/1/revoke

# 多实例下写到 8000、从 8002 读, 验证共享一卷
curl -sS -X POST http://127.0.0.1:8000/artifacts -H 'Content-Type: application/json' \
  -d '{"cache_key":"cross","content_b64":"eA==","dependencies":[]}'
curl -sS http://127.0.0.1:8002/cache/cross
```

## 启动流程修复说明

修复前的问题: 多进程同时挂空卷首启时, 并发执行 `PRAGMA journal_mode=WAL` 与建表 DDL
争抢 SQLite 写锁, 部分进程报 `database is locked` 退出; 且旧代码不检查 WAL pragma
返回值, 可能静默回退到 rollback journal。挂只读旧卷时 `/healthz` 不碰数据库,
健康检查显示正常, 真正上传才在写事务里报 500。建库进程中途死亡也没有接续机制。

现在 `lifespan` 在接流量前完成四步, 任一不过即进程退出、健康检查不绿:

1. **目录可写性探针** — 在数据目录 create/write/fsync/unlink 一个带进程号与随机后缀的
   探针文件 (并发不互踩); 只读卷当场报 `DatabaseUnavailable: 数据目录 ... 只读或不可写`
   并退出, 不带故障启动。
2. **`flock` 独占锁串行建库** — 锁文件 `.cache.init.lock` 随卷走, 跨容器互斥;
   同时启动的进程只有一个执行 WAL 切换/DDL, 其余阻塞等待, 不再撞 `database is locked`。
   建库进程异常退出时内核自动释放 flock, 下一个进程拿锁后重跑同一套幂等 DDL
   (全部 `IF NOT EXISTS`, `schema_meta` 用 UPSERT), 在原卷上接续建库。
3. **结构完备性校验** — 核对三张表与两个业务索引齐全, 并检查 `PRAGMA journal_mode`
   的真实返回值确为 `wal` (pragma 失败时不抛异常只返回当前模式, 必须显式比对)。
   滚动启动发现结构已齐备时只做只读校验, 不发起写事务, 因此旧进程写事务提交前,
   新进程也能立刻读到已提交制品并就绪。
4. **真实健康检查** — `/healthz` 实际查询 `artifacts` 与 `schema_meta`,
   库不可用返回 503; 运行期 SQLite 操作错误统一转成带原因的 503, 不再返回无信息的 500。

## 演示与自测

```bash
./demo.sh                # 演示请求: 上传 → 取用 → 撤回级联失效 → 迟到上传被拒 → 恢复
python3 selftest.py      # API 功能自测(含请求级并发), 针对全新空库运行
python3 selftest_startup.py   # 启动流程自测(仅标准库), 用 uvicorn 子进程模拟多进程共享一卷
```

`selftest_startup.py` 覆盖四类场景 (本机无 Docker 时同样可跑; 依赖不在系统环境时
用 `CACHE_TEST_PYLIBS=/path/to/site-packages python3 -I selftest_startup.py`):

1. **并发首启**: 3 进程同时挂空卷, 全部健康就绪; 库为 WAL、表索引齐备、编号连续、
   一个实例的提交对其余实例立即可见。另含 5 轮 × 4 进程的压力重复验证。
2. **建库中断接续**: 手工造只建出半张表的库并留锁文件, SIGKILL 建库进程后,
   新进程在同一卷接续: 补齐表/索引、已提交数据无损、编号沿用旧序列。
3. **只读旧卷**: 卷上带 `-wal`/`-shm` 残留且目录只读, 进程报告原因退出,
   健康检查不绿 (杜绝"检查正常、上传 500")。
4. **旧卷滚动启动**: 新进程在旧进程未提交写事务进行中即就绪并读到已提交制品、
   未提交行不可见; 写请求在 `busy_timeout` 内排队, 锁释放后成功且编号不重用;
   重启后撤回/级联失效状态、依赖关系与编号序列全部沿用旧库。

## 设计要点

- **失效传播**: 撤回时用递归 CTE 沿 `artifact_deps` 求出所有下游制品, 同一事务内置为无效;
  重复撤回幂等(`invalidated` 为本次新失效的数量)。
- **并发正确性**: 上传与撤回都在 `BEGIN IMMEDIATE` 事务里完成"校验/计算 + 写入",
  SQLite 同一时刻只有一个写事务, 因此不存在"校验时依赖有效、入库后依赖刚被撤回"的窗口:
  要么撤回先提交(上传看到失效, 409), 要么上传先提交(撤回的递归闭包把它一并失效)。
- **读写互不阻塞**: WAL 模式下读不阻塞写、写不阻塞读, 撤回期间无关缓存键的查询照常完成。
- **取缓存不扫描无关制品**: `(cache_key, valid, id DESC)` 索引直接定位该键最新一条有效记录;
  撤回反查走 `artifact_deps(dep_id)` 索引。

## 未完成 / 说明

- 交付环境无 Docker 守护进程, 三个 compose 文件已做 YAML 与配置校验,
  但未在本机实际 `docker compose up`; 等价的多进程共享一卷场景已由
  `selftest_startup.py` 用 uvicorn 子进程完整复现验证。
- 只读卷测试依赖文件权限语义, root 运行时会绕过权限, 自测会跳过该场景
  (容器内以非 root 运行时检查同样生效; 生产建议 Dockerfile 显式使用非特权用户)。
- 无认证鉴权、无容量清理策略(制品只增不删), 生产化时需补充。
