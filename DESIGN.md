# 节点本地 Scratch 检查点：排空安全协议设计

## 1. 问题陈述与失败模式

Stateful Pod 把训练/任务断点写在节点本地 scratch（不走网络存储）。现有实现在节点排空时出现三类竞态：

1. **双写者**：新实例已在目标节点开始恢复，旧实例仍持有本地盘写权限，两个写入者同时修改同一逻辑 scratch。
2. **过早回收**：容量回收（GC）任务仅凭“当前无 attachment”就删除目录，而此时租约、等待队列或已确认检查点仍引用该目录。
3. **代次混合**：客户端重试时同时挂载两个本地卷，恢复读到的是“半新半旧”的检查点，因为未密封（unsealed）的不完整代次与已确认代次混在同一目录。

### 必须满足的目标

- 同一 scratch 任意时刻只有一个有效写入者；旧节点租约失效后无法再提交检查点。
- 已确认（committed/sealed）断点不丢失。
- 新实例恢复前必须拿到一个完整、校验通过的代次。
- 排空 + 恢复端到端 ≤ 30 s。
- 正常本地 I/O 吞吐 ≥ 基线 75%，P99 延迟增幅 ≤ 20%。
- scratch 引用表、attachments、checkpoint 元数据、等待 Pod 队列均有真实内存上界。

## 2. 架构与角色

| 角色 | 职责 |
| --- | --- |
| **Coordinator（协调器）** | 租约/代次发放、attachment 登记、检查点元数据、等待队列、GC 资格判定。状态走 WAL，租约代次单调递增且持久化。 |
| **NodeAgent（节点代理）** | 每个 scratch 一个本地“写门（write gate）”，按 epoch 放行/拒绝写入；接收协调器的栅栏（fence）传播。 |
| **NodeDisk（节点本地盘）** | 保存 scratch 目录与不可变代次；在介质层做 epoch CAS 栅栏，独立于代理生效。 |
| **Pod（工作负载）** | 续约心跳、产出检查点、排空时优雅退出、恢复时校验完整代次。 |

关键设计原则：**数据面永远留在本地盘**，协调器只参与控制面（租约、元数据、引用计数），因此吞吐和 P99 几乎不受影响。

## 3. 核心协议

### 3.1 单调代次租约 + 三层栅栏

每个 scratch 在协调器维护一个严格递增的 `epoch`。获取租约即领取新 epoch：

```
acquireLease(scratch, pod, dir) -> epoch = ++epoch_counter   (WAL 持久化)
heartbeat(scratch, epoch)      -> 续租 TTL，epoch 不符直接拒绝
revokeLease(scratch, epoch)    -> 排空时主动作废；TTL 超时被动作废
```

写入者身份由三层独立机制保证，任何一层失效仍有下一层兜底：

1. **协调器层**：`commitCheckpoint` 校验 `lease.epoch == 调用者 epoch`，过期 epoch 的提交被拒（`COMMIT_FENCED`）。
2. **节点代理层（本地写门）**：`allowWrite(scratch, epoch, pod)` 仅在门记录的 epoch/pod 匹配时放行；排空调用 `fence` 关闭旧门（`LOCAL_GATE`）。即使协调器不可达，门也能在本地阻断。
3. **磁盘介质层（epoch CAS）**：目录头保存 `fenceEpoch`，新租约以 `CAS(旧epoch -> 新epoch)` 抢占；每个代次的每次 `writeChunk/seal` 都比对 epoch，旧 epoch 写入抛 `FENCE_STALE`。这是最后防线，哪怕 rogue Pod 绕过代理直接操作盘也会被拒。

### 3.2 不可变代次与“先密封后确认”

检查点写入采用两代次生命周期，杜绝新旧混合：

```
startGeneration(dir, epoch, gen)   # 建立 open 代次，绑定 epoch
writeChunk(...)                    # 仅 epoch 匹配且 open 可写
digest -> checksum
sealGeneration(dir, epoch, gen, checksum)   # 密封后不可变
commitCheckpoint(meta)             # 仅协调器接受，写入元数据（WAL）
```

- 未密封代次对恢复**不可见**：恢复只从 `sealed` 集合里选最高代次。
- 恢复必须通过 `readGeneration(gen, expectedChecksum)` 校验，校验失败或代次不完整直接报错，绝不带着混合状态启动。
- 代次一旦密封不可变；新写入者只能创建更高 `gen`，无法覆盖历史代次。

### 3.3 单挂载与等待队列

- 协调器 `attach` 保证每个 scratch 同时只有一条 attachment 记录；重复或冲突挂载返回 `ATTACH_CONFLICT`，客户端重试时不会出现双卷。
- 挂载前必须持有有效租约，否则 `ATTACH_NO_LEASE`。
- 暂时拿不到挂载的 Pod 进入**有界**等待队列（上界 `W`），旧 Pod `detach` 时唤醒。

### 3.4 排空调度时序（含本地迁移）

节点本地盘不随 Pod 漂移，因此排空先把最新确认代次复制到目标节点的本地盘，再切换写入者：

```
t0  调度器决定排空 node-a，目标 node-b
t1  迁移最新 sealed 代次：node-a 本地盘 -> node-b 本地盘（副本 fenceEpoch 重置为 0，未认领）
t2  旧 Pod 收到 SIGTERM，优雅宽限期内停止产生新代次
t3  revokeLease(旧 epoch) + 节点代理 fence(旧 epoch)   # 旧写入者立即失效
t4  旧 Pod detach，唤醒等待者
t5  新 Pod acquireLease(新 epoch) -> attach -> 磁盘 CAS(0 -> 新 epoch) 抢占副本
t6  拉取元数据，定位并校验最高 sealed 代次，恢复
```

迁移副本的 `fenceEpoch` 必须重置为未认领状态，由新租约用 CAS 抢占；这样旧 epoch 对新盘天然无效。

### 3.5 GC 安全：引用计数 + 宽限 + 两阶段删除

GC 不再只看 attachment，而是计算复合引用计数，**任一引用存在即禁止回收**：

```
referenceCount(scratch) =
    有效租约
  + 当前 attachment
  + 非空等待队列
  + 最近 R 个已确认检查点（保留窗口）
  + 宽限期内最近出现过的目录（recent-directory grace）
```

删除分两阶段，避免误删后无法恢复：

1. **Tombstone（逻辑删除）**：引用计数为 0 且距上次活动超过 `graceMs` 才打墓碑。
2. **Hard delete（物理删除）**：墓碑再经过一个完整宽限窗口才真正回收空间。

协调器周期性 `gcTick` 执行上述判定；`dirSeen` 表本身也是有界的（见第 5 节）。

## 4. 不变量与论证

| 不变量 | 论证 |
| --- | --- |
| **INV-1 单写入者** | 协调器同一 scratch 仅一条 active 租约；attachment 唯一；磁盘 CAS 保证目录头 epoch 单调，旧 epoch 的任何写/密封均被拒。仿真 `S03/S04/S05` 覆盖。 |
| **INV-2 失效租约不可提交** | 协调器 commit 校验 epoch、代理写门、磁盘 CAS 三层独立拦截；网络分区导致 TTL 过期后心跳返回 `EXPIRED`、提交返回 `COMMIT_FENCED`（`S09`）。 |
| **INV-3 已确认断点不丢失** | 已确认代次计入引用计数，GC 在保留窗口 + 宽限期内不可能回收；密封代次不可变。`checkRecoveryCompleteness` 逐个校验元数据对应代次仍密封且 checksum 一致（`S06`）。 |
| **INV-4 恢复拿到完整代次** | 恢复只选 sealed 代次并强制 checksum 校验，未密封/损坏代次抛错而非启动（`S03` 恢复到 gen 2）。 |
| **INV-5 无并发双挂载** | `attach` 对已有 attachment 冲突报错，等待队列串行化挂载（`S05`）。 |
| **INV-6 GC 不删活引用** | 硬删除前断言引用计数为 0、无检查点、过宽限；违反即 `INV_GC_*`（`S06`）。 |
| **INV-7 状态有界** | 见第 5 节解析上界与仿真水印对账。 |

### 故障注入覆盖

- Rogue 旧写入者在租约撤销后继续写：先被本地门 `LOCAL_GATE` 拦截，绕过代理直写盘再被 `FENCE_STALE` 拦截（`S04`）。
- 双挂载重试：第二次 `attach` 被 `ATTACH_CONFLICT` 拒绝（`S05`）。
- 网络分区：心跳停摆 → TTL 过期 → 写入者关闭（`S09`）。
- 随机化 fuzz：12 个 scratch、随机排空/迁移/重试，全部不变量与预算保持成立（`S10`）。

## 5. 有界状态分析（真实内存上界）

设集群活跃 scratch 数为 `S`，每 scratch 保留检查代数 `R`，等待队列容量 `W`。

| 结构 | 解析上界 | 说明 |
| --- | --- | --- |
| 租约行 `leases` | `S` | 每 scratch 恰好一行 active 租约。 |
| 目录观察表 `dirSeen` | `S·(R+1)` | 每次迁移产生新目录，按 R+1 滚动截断，淘汰最旧项。 |
| `attachments` | `S` | 每 scratch 至多一条。 |
| 检查点元数据 | `S·R` | `commitCheckpoint` 原子裁剪到 R，超窗代次连盘上数据一起删除。 |
| 等待 Pod | `S·W` | 入队前检查 `maxWaitersPerScratch`，超限抛 `WAITER_CAP`。 |

总量为 `O(S·(R+W))`，与节点排空频率、历史迁移次数、客户端重试次数均**无关**——这正是修复“无界增长”的关键：历史目录表与检查点表都做了显式滚动截断，等待队列有硬容量。

仿真取 `S=12, R=3, W=8`，实测最大水印：租约 12、目录表 23（≤48）、挂载 11（≤12）、检查点 36（=36 上界）、等待 1（≤96），全部满足。

## 6. 性能预算对账

### 6.1 数据面（吞吐 / P99）

协议只在控制面增加开销，数据写仍是本地盘直写：

- 每个 chunk 额外一次 epoch 整数比较（纳秒级，无系统调用、无网络）。
- 密封时一次本地 checksum（与写入 50% overlap，摊薄成本）。
- 每代次一次本地 commit RPC（WAL，毫秒级，2 GB 代次中占比可忽略）。

仿真结果（虚拟时钟，基线 500 MB/s、64 MB chunk）：吞吐比 ≈ **0.99**（要求 ≥0.75），P99 比 ≈ **1.00**（要求 ≤1.20）。

### 6.2 排空 + 恢复时延（≤30 s）

预算分解（默认参数，见 `src/config.js`）：

| 阶段 | 典型耗时 |
| --- | --- |
| SIGTERM 宽限 | 0.5 s |
| revoke RPC + 代理 fence 传播 | ~0.3 s |
| 最新代次本地迁移（2 GB @1 GB/s） | ~2.0 s |
| attach + 磁盘 CAS | ~0.35 s |
| 元数据拉取 + checksum 校验恢复 | ~0.2 s |

单实例场景实测 **3.5 s**；fuzz 最坏（串行排空多个 2 GB 代次）实测最大 **28.7 s < 30 s**。迁移只复制最新 sealed 代次而非整个目录，是控制时延的关键。

## 7. 验证器说明

验证器是一个跑在**确定性虚拟时钟**上的离散事件仿真（协程调度，无真实 sleep/网络，可复现）：

- `src/sim/clock.js`：最小堆事件队列 + 生成器协程（sleep/wait 原语），保证零竞态、可重放。
- `src/sim/disk.js`：节点本地盘、epoch CAS、不可变代次、密封/校验、目录迁移与归属注册。
- `src/sim/coordinator.js`：租约、attachment、等待队列、检查点元数据、引用计数与两阶段 GC。
- `src/sim/agent.js`：本地写门。
- `src/sim/pod.js`：Pod 状态机（启动/心跳/检查点/排空/恢复/分区）。
- `src/sim/tracker.js`：不变量断言、GC 安全、恢复完整性、内存水印与性能预算。
- `src/sim/scenarios.js`：10 个场景（S01–S10）。

运行：

```bash
node index.js --all      # 或 npm test
```

退出码 0 表示全部不变量与预算通过；任一违规则非零退出并打印 `INV_*`/`BUDGET_*` 代码。

## 8. 落地映射（真实系统对照）

- 协调器可实现为 CRD controller + 高可用元数据存储（etcd/Raft），epoch 与检查点元数据走 Raft WAL。
- 磁盘 CAS 可映射为本地目录下的 `fence.json` 原子 rename（`rename(2)` 同文件系统原子），或直接用设备级持久化预留/注册机制。
- 节点代理写门对应 DaemonSet 暴露给 Pod 的本地挂载管控（如 CSI node plugin + admission 注入）。
- 本地迁移对应节点间 scratch 同步作业（只传最新 sealed 代次），迁移期间旧代次仍可读、新写入在切换后才开放。
- 若需要节点整体宕机下的持久性，可异步把 sealed 代次复制到远端对象存储作为冷备；该路径不影响本地数据面预算，属可选增强。
