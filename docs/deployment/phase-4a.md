# Phase 4 首个增量 · 设备阶段协调 / Staged device recovery

Host 复用同一份设备事务匹配、复位协议前置判断和最终镜像回读字段。现行单设备与 Fleet 入口保持已有状态推进与返回结果。新增只读 `uff_host.deployment.recovery.reconcile` 用于后续阶段化执行器。

| 当前设备观测 | 阶段化恢复决策 |
| --- | --- |
| 与记录匹配的 pre-BEGIN 快照 | 允许按原事务号协调 BEGIN |
| 同事务 DOWNLOADING、偏移与长度一致 | 从设备提交的检查点继续 |
| 同事务 READY、镜像长度已完整提交 | 记录已准备证据 |
| INSTALLING 或 TRIAL 0，复位日志或外部证据不足 | 阻塞，保留原事务 |
| 有可靠的首次复位依据且当前阶段允许 | 交给执行器复核授权与安全条件 |
| TRIAL 已试运行、CONFIRMING、REVERTING 或设备不可访问 | 等待新的设备证据 |
| 本地 APP 报告确认 | 仍需检查实际镜像回读 |
| 事务、镜像或检查点矛盾 | 阻塞 |
| 匹配事务已终止或回滚 | 记录未完成 |

后续 Device Executor 负责重连、制品快照、串行化设备 I/O、持久化副作用意图与接入独立证据。目前的收敛只给出阶段决策。保留轨迹可用于审查 ACK 丢失与意图落盘后尚未发送的区别。

```sh
python -m unittest discover -s tests -p test_staged_recovery.py -v
```

The new classifier consumes observations and returns a decision without touching the transport. It treats an uncertain reset as a block and distinguishes APP confirmation from final readback. Existing device entry points reuse matching helpers and retain their current execution contracts.
