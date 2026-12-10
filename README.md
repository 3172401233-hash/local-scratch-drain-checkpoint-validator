# local-scratch-drain-checkpoint-validator

节点本地 scratch 检查点在节点排空场景下的安全协议设计与仿真验证器。

## 背景问题

Stateful Pod 用节点本地盘保存断点，排空时存在双写入者、GC 提前回收“无引用”目录、
客户端重试双挂载导致新旧 checkpoint 混合三类竞态。

## 解决方案

详见 [DESIGN.md](DESIGN.md)。核心机制：

- 单调 epoch 租约 + 三层栅栏（协调器 / 节点代理写门 / 磁盘 CAS），保证同一 scratch 单写入者。
- 不可变代次 + 先密封后确认，恢复强制 checksum 校验，杜绝代次混合与断点丢失。
- 单挂载 + 有界等待队列，拒绝并发双卷。
- 引用计数 + 宽限期 + 两阶段删除，GC 绝不回收活引用。
- 所有控制面状态具备解析内存上界 `O(S·(R+W))`。

## 运行

```bash
node index.js --all   # 或 npm test，零依赖，Node >= 18
```

退出码 0 表示 10 个场景的全部不变量、30s 排空预算、75% 吞吐 / 120% P99 预算、
内存上界均通过；违规则打印 `INV_*` / `BUDGET_*` 并非零退出。

## 目录结构

```
index.js                 验证器入口与报告
src/config.js            全部时序/容量/预算参数
src/sim/clock.js         确定性虚拟时钟（生成器协程 + 最小堆事件队列）
src/sim/disk.js          节点本地盘、epoch CAS、不可变代次、目录迁移
src/sim/coordinator.js   租约、挂载、等待队列、检查点元数据、两阶段 GC
src/sim/agent.js         节点本地写门
src/sim/pod.js           Pod 状态机（心跳/检查点/排空/恢复/分区）
src/sim/tracker.js       不变量断言与预算/水印校验
src/sim/scenarios.js     S01–S10 故障注入与性能场景
```
