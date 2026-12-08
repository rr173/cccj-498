# pg-boss 在线队列迁移工程

把正在运行的渲染作业从**旧 PostgreSQL 队列（OLD）**在线迁到**新队列（NEW）**，期间客户通过一个**独立的 RabbitMQ**（本工程用进程内 broker 模拟）持续提交，并支持**在线切换认领权**。

## 要保证的不变量

1. **双库可收到同一逻辑作业**：接入层对每个请求双写 OLD 与 NEW，各自幂等。
2. **本地标识重合也不互相覆盖**：两个库的本地 id 只在各自库内有意义；一切跨库关联与结果键都使用稳定作业号 `jobKey`。本地 id 由 `jobKey + side` 确定性派生并按侧命名空间隔离。
3. **已有效认领的任务，原工作端可提交结果**；**租约过期后被重新认领的任务，只接受现行认领的结果**。
4. **结果按稳定作业号查询**，且停止输入后每件已确认作业**最终恰有一个结果**。
5. 整个压测窗口内，接收 / 认领 / 查询三个服务入口**零非预期失败**。

## 架构

```
客户
 │  publish（publisher confirm，失败重试）
 ▼
独立 Broker（RabbitMQ 替身：at-least-once、ack/nack 重投、可用性开关）
 │  consume
 ▼
Ingress（双写，幂等）
 ├── acceptJob ──► Coordinator 控制面库（独立第三个 DB）
 ├── enqueue OLD ─► PGlite #1 + pg-boss（旧队列）
 └── enqueue NEW ─► PGlite #2 + pg-boss（新队列）
                      ▲                ▲
              OLD Worker        NEW Worker（fetch → coordinator.claim → 续租 → complete）
                               │
                        所有认领/围栏/结果裁决都在 Coordinator
```

三个数据库彼此独立：OLD、NEW 是各自的嵌入式 PGlite（生产中是独立 PG 集群），Coordinator 是第三个独立控制库。没有任何队列库对跨库身份有裁决权。

### Coordinator（控制面，`src/coordinator.ts`）

单库四张表：

| 表 | 作用 |
|---|---|
| `migration_config` | 单行阶段机 `old-only → draining → new-only`，每次变更递增 `config_version` |
| `migration_jobs` | 每个逻辑作业一行，主键即稳定 `jobKey` |
| `migration_claims` | 每作业至多一条在途认领，含 `side / epoch / token / lease_expires_at / settled` |
| `migration_results` | 恰好一次的结果存储，对 `jobKey` 唯一 |

**围栏（fencing）机制**

- 每次（重新）认领产生严格递增的 `epoch` 与一次性 `token`。
- 租约未过期：同侧重复 fetch 拿回同一 epoch/token（幂等）；异侧拿到 `claimed-elsewhere`，本地重排，不抢单。
- 租约过期：新认领写入 `epoch+1` 与新 token，旧 token 被**永久围栏**——它的续租与提交结果一律以 `not-current-claim` 拒绝。
- 完成时把认领情 `settled=true` 而非删除：同一 epoch/token 的网络重试幂等放行，被取代的认领仍被围栏。
- pg-boss 自身的 attempt fence（`{id, retryCount}`）是第二道防线，本地过期 attempt 的 settle 是 0 行 no-op。

**单连接注意**：嵌入式 PGlite 只有一条连接，因此 Coordinator 的**所有**数据库访问（含只读）都经同一把 JS 互斥锁串行化，避免只读查询与 `BEGIN…COMMIT` 事务在同一连接上交错破坏事务边界。生产用连接池 PG 时，这把锁退化为普通的行锁事务。

### 在线切换（`src/system.ts`）

- `old-only`：仅 OLD 可认领。
- `draining`：启动 NEW worker，两侧都可认领，由 Coordinator 阶段门与租约裁决；NEW 负责捞回 OLD 租约过期的作业。
- `new-only`：先优雅停止 OLD worker（在途本地作业重排），再翻阶段，此后 OLD-side 认领永不被授予。

### 平滑重载（`src/worker.ts`）

worker 轮询 `config_version`，发现 bump 即热加载运行参数（批大小、轮询/心跳间隔、渲染时长），不丢弃任何在途认领；非法字段被忽略，绝不采用不安全配置。

## 结果归档（`src/archiveStore.ts` + 协调库扩展）

已完成作业的结果正文长期累积在协调库。归档把**一组稳定作业号按一个归档批号**搬到一个**可独立携带的本地归档目录**，并释放协调库中这些结果的正文存储。归档目录只依赖本地文件系统（仅 node 内置模块），拷贝到任意机器后**离线**即可打开读取，无需渲染服务、broker 或任何数据库。

### 要保证的不变量

1. **整批接受 / 整批拒绝**：批内每个作业都必须存在且 `completed`；任一作业未知或未完成，整批在写入前被拒绝（`unknown-job` / `job-not-completed`），协调库与归档目录都不留痕迹。
2. **批号幂等**：同一批号 + 相同作业集合重送，返回原归档回执（`replayed: true`），不重复写、不重复释放正文。
3. **批号冲突显式拒绝**：同一批号 + 不同集合，抛 `archive-conflict`，原批次保持不变。
4. **共享作业只存一份正文**：作业被后续批次再次包含时，帧里只写 `{ ref: 属主批号 }`，解析时透明跳到属主批次那一份正文；一份作业永远不会出现两份不同的归档正文。
5. **释放正文、查询不变**：归档成功后协调库保留完成身份与必要元数据（`side / epoch / completed_at`、归档标记与属主批号），仅把 `migration_results.output` 置空；稳定作业号查询经归档标记透明回填，返回与归档前**逐字段相同**的完整结果，包括原本就是 JSON `null` 的结果（SQL 层已无法区分"置空"与"原本 null"，靠 `archived` 标记 + 帧内原值还原语义 null）。
6. **离线自洽**：仅凭归档目录即可按批号列出完整成员并读取结果。
7. **读事务快照隔离**：多个读事务并存，各自看到打开时的已提交视图，永远看不到半个批次；新提交与在线整理不改变旧视图。
8. **在线整理不阻塞**：整理期间旧读事务继续读、新批次照常提交、渲染与查询持续可用，不等待旧读事务结束；旧读事务关闭后才物理释放被替代的日志文件。
9. **崩溃安全**：进程在最后一个写入单元只落了部分内容时退出，重开同一目录与同一持久协调库后——已确认批次及其结果全部保留；未应答批次要么完整可见、要么无任何归档记录，重送同一批次正常收敛；绝不丢失合法渲染结果，也不会让一份作业出现不同归档正文。

### 磁盘布局

```
<archiveDir>/
  MANIFEST.json            已提交视图（带 sha256 校验，tmp+rename+目录 fsync 原子替换）
  segments/seg-NNNNN.log   只追加帧日志，活动段超限自动滚动；整理后重写为新段
  obsolete/                被整理替代、等待旧读事务关闭后释放的段
  tmp/                     整理/清单的临时文件，每次打开时清空
```

帧格式（小端）：`magic 'PBA1'(4B) | bodyLen uint32 | body JSON | crc32 uint32`，CRC 覆盖头部与正文。任何 magic/长度/CRC 校验不过的帧都不会被读出，因此撕裂的尾部永远不可能呈现为"半个批次"。

`MANIFEST.json` 记录代次（generation）、存活段、每批帧的 `segment/offset/length`、规范成员集合，以及 `jobKey -> 属主批号` 映射。

### 读事务与在线整理（MVCC）

- `openReadTransaction()` 钉住打开时刻的 generation，并对该视图命名的每个段加引用计数 pin。
- 整理把所有已提交帧**逐字节拷贝**（不重新编码，校验和持续有效）到一个新段，原子切换清单后，把旧段移入 `obsolete/` 并登记 retire。
- 被 retire 的段在仍有 pin 时**绝不启动 unlink**（pin 键统一为裸段名，与物理位置解耦；读事务在 `segments/` 找不到时回退到 `obsolete/` 打开）。最后一个读事务 `close()` 后才物理删除；无 pin 时立即删除。
- 提交与整理共用一把写互斥锁，读路径完全无锁、同步定位读（pread 风格），多读者不阻塞写者。

### 崩溃恢复（重开时 reconcile）

追加与清单提交串行，所以磁盘与清单之间的偏差只可能是**活动段尾部**。重开时逐段回放帧：

- 清单已命名的帧必须逐字节校验通过、且位置/seq 与清单一致，否则报 `archive-corrupt`（拒绝猜测、绝不返回错误正文）。
- 清单未命名的完整帧（丢失了 rename）或任何被截断的帧，视为未提交，把活动段截断到最后一个完好帧的偏移；密封段出现意外尾部则判损坏。
- `tmp/`、`MANIFEST.tmp.json`、`obsolete/` 残留以及清单不再命名的段，在打开时清理。

协调库侧的归档在一个 SQL 事务内完成（准入校验 → 归档帧落盘 → 写批次/属主索引 → 释放正文 → COMMIT）。事务回滚则协调库无任何变更；此时归档目录里可能残留一帧未被清单引用的数据，重开 reconcile 会将其截断，重送同批号即可干净收敛。

### 协调库新增表

| 表 | 作用 |
|---|---|
| `migration_results`（扩展） | 新增 `archived / archive_batch / owner_batch`；归档后 `output=NULL` 但身份与元数据保留 |
| `migration_archive_batch` | 每个已接受批号一行：规范成员集合、段、seq、时间 |
| `migration_archive_job` | `jobKey -> 属主批号`，主键保证一个作业只有一份归档正文 |

### 主要 API

```ts
// 装配：传入持久控制库目录与归档目录（均可选；不给则为内存态）
const system = new MigrationSystem({ controlDataDir, archiveDir, oldWorker, newWorker })
await system.start()

// 运营入口：按批号提交一组稳定作业号（整批准入、幂等、冲突拒绝）
const receipt = await system.service.archive('batch-2026-12', [jobKey1, jobKey2])

// 稳定作业号查询：归档后仍返回完整结果（含原本为 null 的 output）
const result = await system.service.query(jobKey1)

// 在线整理：回收被替代日志，不阻塞读事务/写入/渲染
await system.compactArchive()

// 离线读取：仅用归档目录，无需任何数据库或服务
const store = await ArchiveStore.open(archiveDir)
const tx = store.openReadTransaction()
tx.listBatchIds()          // 按提交顺序列出批号
tx.listMembers(batchId)    // 该批完整成员
tx.readBatch(batchId)      // 成员 + 完整结果
tx.close()
```

## 目录

```
src/
  types.ts       领域类型与错误码（含归档类型）
  broker.ts      RabbitMQ 替身（confirm、ack/nack 重投、断网/容量开关）
  coordinator.ts 控制面：登记、认领围栏、租约、结果、归档事务与透明回填
  archiveStore.ts 可携带本地归档目录：只追加帧日志、MVCC 读事务、在线整理、崩溃恢复
  queueStore.ts  单侧 pg-boss 队列封装（幂等 enqueue、attempt-fenced settle）
  ingress.ts     双写接入
  worker.ts      轮询、认领、心跳续租、围栏感知的渲染与提交
  service.ts     接收/查询/归档服务门面（错误全归类）
  system.ts      装配根 + 在线切换 + 平滑重载 + 归档挂载/整理
  stress.ts      压测驱动与报告
test/            vitest 测试（含归档存储、归档服务、在线整理并发、崩溃恢复）
scripts/stress.ts 可独立运行的压测 CLI
```

## 运行

```bash
npm install
npm test          # vitest 全量测试（迁移 + 归档）
npm run typecheck # tsc --noEmit
npm run stress    # 端到端压测；JOBS=N 调整作业数，NO_BROKER_TOGGLE=1 关闭断网
```

## 压测如何验证两条硬保证

压测窗口内并发运行：独立 DB/MQ、双侧 worker（含一定比例的"心跳冻结"停顿）、持续提交与稳定号查询，同时进行双写、两次阶段切换与两次平滑重载，并穿插 broker 断网窗口。

结束时断言：

- `unexpectedErrors === 0`、`workerErrors === 0`：服务入口零非预期失败（broker 断网只产生可分类、可重试的 `submitRetries`）。
- `results === confirmed`、`missingResults === []`、`duplicateResults === 0`：每件已确认作业恰好一个结果。
- `maxEpoch >= 2`：真实发生过租约过期后的跨侧重认领与围栏。
- `sideBreakdown` 同时含 old 与 new：工作负载确实在两个独立库间迁移。
