# SHA-256 文件校验平台

基于 **Flask + SQLite + Redis Streams** 的制品校验、双 worker 与晋级发布服务。

## 功能

- 浏览器上传 **不超过 2 MiB** 的文件，并填写预期 SHA-256（64 位十六进制）。
- 页面分组展示：待校验/校验中（pending/processing）、校验通过（passed）、
  摘要不符（failed），并显示实际摘要、尝试次数、入队次数与错误信息。
- **只有 `passed` 的制品可以下载**；其它状态访问下载接口返回 403。
- 两个 worker 副本以同一消费组（`verifiers`）的不同 consumer 身份运行，
  共享分片、互为冗余。
- **晋级发布**：在页面对 `passed` 制品填写版号晋级；系统把原件复制到独立的
  `releases/` 发布目录并核对已确认 SHA-256，然后原子切换固定下载地址
  **`GET /releases/stable`**、页面制品信息与版号。

## 可靠性设计（与需求逐条对应）

1. **已受理上传不会丢失。** 文件落盘与 SQLite 中 `pending` 行的提交先于任何
   Redis 操作；web 进程内置 reconciler 线程，对所有未绑定 stream 消息的
   pending 行反复 `XADD`。入队失败（Redis 宕机）只记录带指数退避的失败计数，
   行保持 pending，恢复后自动派发；web 重启后从数据库继续。
2. **worker 失联可接续。** worker 仅在结论事务提交后才 `XACK`。被 kill -9 时
   消息留在消费组 PEL 中；另一个 worker 通过 `XAUTOCLAIM`（空闲超过
   `CLAIM_MIN_IDLE_MS`，默认 10s）接管。接管时用条件 UPDATE 认领，且只接受
   与当前行绑定消息 ID 一致的消息，避免旧消息误改新任务。
3. **重复处理不产生第二份结论、不改写已确认结果。** 所有状态迁移都是带
   `WHERE status = ?` 条件的事务 UPDATE：
   - `claim_for_processing` 只接受 `pending` 行；
   - `finalize_artifact` 只接受仍是本 worker 持有的 `processing` 行；
   - 终态（passed/failed）行对任何重复/接管消息都直接 ACK 丢弃，永不更新。
4. **读取失败 ≠ 摘要不符。** 哈希过程中的 `OSError`（文件缺失/权限/IO 错误）
   会让行退回 `pending` 并做指数退避重试（保留错误信息），ACK 旧消息后才解绑
   stream 绑定，保证同一作业任何时刻至多一条在途消息；只有成功读取且摘要不同
   才写 `failed`。
5. **重启保持状态与下载资格。** 结论存于 SQLite（WAL 模式，持久卷），
   Redis 开启 AOF。即使 Redis 数据丢失，reconciler 也会扫描卡在
   `processing` 且 PEL 中已无对应消息的行，重置为 pending 重新派发。
6. **下载资格只看数据库确认状态**，不依赖内存或队列状态。

## 晋级发布（promotion）的可靠性设计

发布工程师只在网页选择 **`passed`** 制品并填写版号（页面所见），服务端不相信
表单里的任何事实，全部对照数据库中已确认的行重新校验。流程（`app/promotion.py`）：

1. **前置校验**：制品仍存在、状态仍为 `passed`、带有已确认 SHA-256、原件在盘。
   任何一项不满足立即中止，**当前稳定版不变**。
2. **独立目录复制**：以 `.tmp-<uuid>-<digest>` 临时名流式复制原件到独立的
   `releases/` 目录（与上传存储 `artifacts/` 完全分离），复制后 `fsync`。
   原件缺失、复制中变化、磁盘写满等 `OSError` 都让晋级中止并清理临时文件。
3. **副本核对**：对副本重算 SHA-256 并与已确认摘要比对，同时再次哈希原件——
   复制期间原件被改动会被发现，半份/损坏副本永不发布。
4. **原子发布**：临时文件 `rename` 为以摘要命名的最终文件（同目录原子操作）。
   文件名即内容哈希，**相同版号的并发/迟到副本物理上无法覆盖胜出者的字节**。
5. **原子登记与切换**：在单个 `BEGIN IMMEDIATE` 事务内插入 `releases` 行并
   upsert 单行 `stable_pointer`。固定地址、页面制品信息、版号三者一起提交，
   要么全切换、要么都不变。

对应的并发与故障保证：

- **同版并发只有一份生效。** `releases.version` 唯一约束 + 立即事务序列化；
  落败者收到冲突提示，指针保持指向胜出者。不同摘要的副本文件名不同，互不覆盖。
- **迟到副本不能覆盖。** 已发布文件内容寻址且不可变；重复使用已存在版号一律
  拒绝（`UNIQUE(version)` 是硬兜底），新晋级必须使用新版号。
- **在途下载不受切换影响。** `/releases/stable` 在请求开始即快照 stable 行，
  指向的文件不可变；切换后新请求取新版，已开始的旧请求继续完整返回旧版字节与
  摘要（响应头带 `X-Release-Version` / `X-SHA256`）。
- **复制与登记之间崩溃，重启只认最后确认版。** web 启动时
  `sweep_unconfirmed()` 删除所有 `.tmp-*` 碎片和没有已提交 `releases` 行的
  发布文件；没有登记的半份新副本永远不可达，stable 指针只随提交移动。
- **原上传、队列校验、按制品 ID 下载均不受影响。** 发布目录是原件的独立副本，
  原文件与 `artifacts/<id>/download` 路径保持原样。

## 目录结构

```
app/
  config.py       环境变量配置
  db.py           SQLite 模式与全部条件状态迁移（幂等核心 + releases/stable 事务）
  queue.py        Redis Streams：组、XADD、XREADGROUP、XAUTOCLAIM、XACK
  checksums.py    SHA-256 流式计算与格式校验
  reconciler.py   web 内线程：补发入队失败的任务 + 回收孤儿 processing 行
  worker.py       校验 worker 进程
  promotion.py    晋级：复制、副本核对、原子发布、启动崩溃恢复清扫
  web.py          Flask 页面、上传、按 ID 下载、晋级、/releases/stable
  templates/      单页界面（stable 面板、晋级表单、发布历史）
tests/
  e2e_test.py          14 项端到端场景（见下）
  orphan_reap_test.py  Redis 数据丢失后的孤儿回收专项
  promotion_test.py    20 项晋级发布场景（单元 + 全栈，见下）
```

## docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

服务组成：`redis`（AOF 持久化 + 健康检查）、`web`（8000 端口）、
`worker`（`deploy.replicas: 2`，即两个独立 consumer）。数据分别存于
`app-data` 与 `redis-data` 卷。

### 主要环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `MAX_CONTENT_LENGTH` | `2097152` | 上传上限（字节） |
| `CLAIM_MIN_IDLE_MS` | `10000` | XAUTOCLAIM 接管的空闲阈值 |
| `PROCESSING_STALE_SECONDS` | `120` | 多久的 processing 行参与孤儿扫描 |
| `DISPATCH_INTERVAL_SECONDS` | `2` | reconciler 轮询间隔 |
| `SIMULATE_READ_FAILURE` | 未设置 | 设为 `1` 时 worker 模拟文件读取失败（测试用） |
| `PRE_FINALIZE_DELAY_MS` | `0` | 结论写入前延时（测试 kill 窗口用） |
| `RELEASE_DIR` | `<DATA_DIR>/releases` | 独立发布目录（晋级副本，按 SHA-256 命名） |
| `PROMOTE_COPY_DELAY_MS` | `0` | 晋级复制每块之间的延时（并发竞态测试用） |
| `PROMOTE_CRASH_STAGE` | 未设置 | `copy`/`commit`：在对应阶段崩溃（恢复测试用） |

## 本地（无 Docker）验证

仓库测试在本机直接运行编译版 redis-server 与多进程，覆盖与 compose 相同的
代码路径：

```bash
python3 -m venv --without-pip .venv        # 本机若缺 pip 先 bootstrap
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip install requests   # 测试脚本需要 requests
.venv/bin/python tests/e2e_test.py
.venv/bin/python tests/orphan_reap_test.py
.venv/bin/python tests/promotion_test.py
```

`tests/e2e_test.py` 的 14 项检查：

- T1 正常上传 → passed → 可下载且字节一致
- T2 Redis 宕机时上传仍被受理；行保持 pending 且记录入队失败；恢复后自动派发通过
- T3 摘要不符 → failed，下载 403，记录实际摘要与 mismatch 原因
- T4 超过 2 MiB 请求被拒且不留数据库行
- T5 读取失败只重试不判失败；恢复后重试通过
- T6 worker 在 ACK 前被 SIGKILL，另一 worker XAUTOCLAIM 接管且只产出一份结论
- T7 手工重投同一消息，已确认行零变化（updated_at 不变、无重复行）
- T8 web/worker/redis 全部重启后状态与下载资格保持
- T9 稳态下消费组 PEL 为空（无悬挂消息）

`tests/promotion_test.py` 的 20 项检查（U1–U6 为进程内状态机单测，
P1–P9 为全栈端到端）：

- U1/U2 晋级登记与 stable 指针移动；同版并发落败者被拒、胜出者保持
- U3/U4/U5 原件缺失 / 写盘失败 / 复制中原件变化：全部中止且 stable 不变、
  无临时碎片
- U6 启动清扫只保留已登记的发布文件
- P1/P1b 晋级后 `/releases/stable` 返回字节、摘要、版号；按 ID 下载仍可用
- P2/P3 非 passed 制品与缺失原件的晋级被拒
- P4 同版并发晋级恰好一份生效，stable 字节与摘要正确
- P5 版号复用永久拒绝；新版号原子切换；旧发布副本保持不可变
- P6 切换前已开始的下载完整返回旧版字节与摘要，新请求取新版
- P7 复制中崩溃（临时碎片）与登记前崩溃（未登记文件）：重启清扫后只提供
  最后确认的稳定版
- P8 全量重启后 stable 保持；新上传仍走队列通过并可按 ID 下载
- P9 页面展示 stable 面板、发布历史与晋级表单

## 已知限制 / 遗留项

- 单机 SQLite，未做读写分离或多实例共享；容器化部署依赖共享卷，多 web 副本
  场景需改用 Postgres 等网络数据库。
- 消费组仅在 Redis 可用后由 reconciler/worker 幂等创建（`BUSYGROUP` 视为正常）。
- 无鉴权与用户隔离，适用于内网/演示场景；公网部署需加认证与传输加密。
- 读失败为无限重试（带退避上限 60s），没有死信队列与人工介入界面。
- 上传文件名经 `secure_filename` 清洗，制品内容原样保存、不做病毒扫描。
