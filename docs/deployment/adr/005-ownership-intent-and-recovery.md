# ADR-005 · 所有权、意图与恢复 / Ownership, intent and reconciliation

状态 / Status · Proposed

## 生命周期

| 类别 | 持有者 | 释放所需依据 |
| --- | --- | --- |
| Execution Lease | 当前 Attempt 和 Coordinator 代际 | 调用停止且会话关闭，完整记录可重试的安全点。旧执行者已退出或被可靠撤销权限 |
| Transaction Ownership | 同一 DeviceJob | 匹配的终态加设备及工位证据，或明确记录的人工交接 |
| Hazard Reservation | 同一 Job 或 Run 持有的受影响资源域 | 已从设备和电源反馈核验脆弱阶段结束 |
| Safety Hold | 工位独立 Provider 的有效所有者，本地保存记录 | 经发布约束、全组读回及授权验证，取得独立解除结果 |

租约超时只触发检查和协调。设备端缺少通用 fencing 能力。0.3 单机恢复需通过 OS 锁和独占访问权限证明旧写入者已停止，再提升代际。尚存的未知主机/旧进程时阻断写入。旧代际返回的结果不得推进状态。正常错误和 Worker 异常关闭会话并保留持久所有权。进程崩溃后遗留的互锁、危险预约与 Job 根据证据继续持有。

## Intent / Observe

每个有副作用的阶段保留稳定操作 ID、DeviceJob、原始事务号与 manifest digest、前置快照、授权与拓扑代际、所需资源和意图状态。进入派发后发生掉线时，恢复读取设备并同预期比较。日志可以证明作出过决定。跨主机与 MCU 的实际执行依据来自设备状态与物理观测。低层请求重传沿用协议语义。重试 Task 追加 Attempt，始终保留同一事务号。已终止且决定再次安装时，以独立审批提交新的 DeviceJob。

| 崩溃或不确定点 | 可执行的恢复 |
| --- | --- |
| 计划保存，尚未派发 | 重读审批、工位代际、依赖与资源 |
| BEGIN 意图前后、ACK 丢失 | 匹配已记录事务及清单则继续核对。仅当实时设备符合保存的精确 pre-BEGIN 快照且旧执行者已停止时，可用相同事务号发 BEGIN。其他情况阻塞 |
| WRITE ACK 丢失 | 以匹配事务的 committed 偏移及 Core 续传合同恢复。按现有 Client 核对 received 内的未提交数据。偏移或摘要矛盾时停止 |
| END ACK 丢失 | 检查 READY、事务、清单及长度。重试须满足当前 Core 可重放合同 |
| ACTIVATE ACK 丢失 | 查询实际阶段和事务。匹配 READY 时仅在合同明确允许时再次激活。安装、试运行等阶段继续观察 |
| REBOOT 意图后无可靠应答 | 先观测同一设备、事务、清单、阶段及尝试数。见下文 |
| 试运行、掉线或回滚 | 试运行等待 APP 证据，释放可释放的临时资源。识别到回滚阻断依赖并保存失败证据。失联保持持久预约与适用硬件互锁 |
| 全体已确认，互锁解除前/ACK 丢失 | 查询 Provider 所有者及代际，重新核对全体镜像与安全条件。无法区分仍持有或已解除时暂停恢复 |

### REBOOT 决策边界

现有 Core `INSTALLING` 或 `TRIAL && attempts == 0` 表示协议可接受复位的必要条件。设备、兼容版本与工位的观察还须能证明同一事务仍需要首次复位，且上次命令没有已生效或在途的同类影响。仅有相同阶段或零尝试数仍存在歧义时进入 BLOCKED_RECOVERY。若已见到试运行尝试增加、确认、回滚、失败，转为观察或收尾。未来若要扩大自动协调范围，先由 Core 与 Host 联合验收更强的观测证据，例如可可靠区分一次启动的标识。0.3 设计不要求先改变 wire protocol。[Core 复位合同](https://github.com/X-Gen-Lab/universal-boot/blob/c43177ab3271a664ec60bd893aa900c2a59b796b/src/protocol/README.md#L45) · [RC4 Client](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/update.py#L138)

## English decision

Execution leases, durable job ownership, hazard reservations and hardware safety holds have distinct lifetimes. Expiry starts reconciliation. Stable transaction identity and device observations govern recovery. Ambiguous reset delivery blocks further reset until sufficient evidence exists. Cross-process cutover requires proof that older writers have lost access.
