# 备份恢复服务(读调度仿真)

多个恢复请求共享同一块备份磁盘的读调度服务。完整链路:

```
依赖清单 ManifestService ──> 读调度 Scheduler + Engine ──> 结果发布 ResultPublisher
解析请求要读哪些块           共享顺序读 / 期限插队 /          每个请求的恢复结果、
哪些文件实际缺失             取消时保留共同块                受影响请求、磁盘指标
```

## 运行

```bash
python3 run_sample.py            # 跑小样本对比,报告写入 out/
python3 -m unittest discover -s tests -v
```

## 模块

| 模块 | 职责 |
|---|---|
| `restore_service/model.py` | 磁盘模型(顺序读便宜、寻道贵)、请求/文件/取消事件 |
| `restore_service/manifest.py` | **依赖清单**:对照备份目录解析文件→块;目录里没有的记为**实际缺失文件**;标出关键块、冷块 |
| `restore_service/scheduler.py` | **读调度**:`SequentialScheduler`(磁盘顺序优先)与 `DeadlineScheduler`(按完成期限插队);冷文件一起取 |
| `restore_service/engine.py` | 驱动磁盘:到达/取消/过期,块分发给所有等待者(共享读),取消时截断批次 |
| `restore_service/publisher.py` | **结果发布**:事件流 + 每请求结果 + 受影响请求 + 指标汇总 |
| `restore_service/service.py` | `RestoreService`:把三个阶段串成完整链路 |
| `restore_service/sample_workload.py` | 小样本:6 个请求、128 块磁盘、共享文件/冷文件/紧截止/取消/缺失文件 |

## 关键机制

- **共享顺序读**:多个请求等待同一块时,一次物理读分发给所有等待者(`shared_read_savings` 指标)。
- **先取关键文件**:`DeadlineScheduler` 发现某请求剩余时间不足以读完关键文件时,把它切到
  `CRITICAL_ONLY` 模式,其关键块插队先读;关键文件取完后恢复正常模式补取剩余块。
- **取消时保留共同块**:批次读到一半遇到取消会被截断 —— 已读的共同块照常分发给其他请求,
  未读的共同块留在队列,只有被取消请求独占的块被丢弃(报告记录 `retained_shared_blocks_inflight` /
  `kept_pending_for_others` / `dropped_sole_blocks` 及受益者)。
- **一起取冷文件**:顺序读批次结束时,磁头后方 `cofetch_window` 内的冷文件块顺带读出
  (间隙块计入 `blocks_wasted`),省得以后专门为冷文件寻道。
- **受影响请求记录**:取消(含保留细节)、过期(含未恢复文件、错过的关键文件)、逾期完成(含晚多久)。

## 小样本对比结果(实际运行输出)

| 指标 | sequential 磁盘顺序优先 | deadline 期限插队 |
|---|---:|---:|
| 总耗时 makespan | 121.0 | 140.7 |
| 寻道次数 / 总耗时 | 7 / 44.4 | 8 / 62.1 |
| 物理读块(浪费) | 76 (12) | 78 (12) |
| 共享读节省 | 42 | 42 |
| 一起取冷文件 | 2 个 / 10 块 | 2 个 / 10 块 |
| 按期完成 | 3/5 | **4/5** |
| 关键文件全部按时 | 0/2 | **2/2** |

- **sequential**:吞吐高、寻道少,但 R2 的关键文件 `db-shard` 晚了 5.5,R5 的关键文件 `snap-meta`
  没赶上截止(过期)。
- **deadline**:R5 的 `snap-meta` 插队抢到(t≈32 ≤ 48),R2 关键块两次插队在 t=62.4 按期完成;
  代价是多一次长寻道、总耗时 +16%。R5 的非关键文件 `snap-data` 仍来不及 → 过期但关键文件保住。
- 两种策略下 R4 都在 t=15 被取消:在途共同块 8–15 保留给 R1/R2/R3,独占块 70–79 被丢弃。
- **实际缺失文件**(依赖清单阶段记录,两种策略一致):R3 缺 `idx-legacy`;R6 缺 `ghost-file-1`、`ghost-file-2`。

## 说明与简化

- 时间是离散步进加连续计费:读块按 `transfer_time` 计费,换位置按
  `seek_base + 距离 × seek_per_block` 计费;批次是调度的最小单位。
- 新到达的请求不打断正在读的批次(取消会截断批次,以展示共同块保留)。
- 逾期但仍在读完的请求记为 `completed` + `deadline_met=false`;截止时仍未完成的记为
  `expired` 并放弃剩余块。
