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

## 目录

```
src/
  types.ts       领域类型与错误码
  broker.ts      RabbitMQ 替身（confirm、ack/nack 重投、断网/容量开关）
  coordinator.ts 控制面：登记、认领围栏、租约、结果
  queueStore.ts  单侧 pg-boss 队列封装（幂等 enqueue、attempt-fenced settle）
  ingress.ts     双写接入
  worker.ts      轮询、认领、心跳续租、围栏感知的渲染与提交
  service.ts     接收/查询服务门面（错误全归类）
  system.ts      装配根 + 在线切换 + 平滑重载
  stress.ts      压测驱动与报告
test/            vitest 测试（30 个）
scripts/stress.ts 可独立运行的压测 CLI
```

## 运行

```bash
npm install
npm test          # vitest，30 个测试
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
