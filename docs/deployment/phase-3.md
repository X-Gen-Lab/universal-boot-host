# Phase 3 · DAG Scheduler 与模拟执行 / DAG Scheduler and simulated execution

`uff_host.deployment.scheduler.Scheduler` 在唯一协调线程推进一个或多个 Run。应用注入执行函数，按配置使用有限线程池。测试使用立即执行的 Fake Pool、确定性时钟和实际并发屏障。阶段验收全部使用模拟任务。

- 只派发已获审批、前置证据满足的任务。对于 DeviceJob 使用稳定设备资源键，同一 Job 多阶段保持同一事务上下文。
- 同一 SQLite 提交保存完整资源租约、Attempt 和派发事件。完成时以同一提交写状态、证据和释放租约。依赖与资源冲突可以从 Run 事件解释。
- 取消只接受从未派发的任务。暂停使用独立协作信号。批次暂停停止新增派发并等待当前 Worker 到达安全点。
- 独立策略允许无关分支继续，其他策略在失败后停止向普通分支推进。失败前置永不满足依赖。
- 有界重试等待持久化。进程退出后，旧代际下未完成的 Attempt 进入 RECOVERING。重新附加 Run 后，需要记录核验依据才恢复同一任务。调度计划当前由调用方选择附加。
- 事件暴露 Run、Task、Job、Attempt、顺序和等待原因。Phase 6 的 Qt 投影继续使用 Host 事件作为数据来源。

```sh
python -m unittest discover -s tests -p test_scheduler.py -v
```

The coordinator schedules ready work with atomic resource admission, bounded concurrency and durable task timers. Its step-based interface is deterministic under a fake clock. Device transport, APP confirmation and physical safety remain outside this simulated executor.
