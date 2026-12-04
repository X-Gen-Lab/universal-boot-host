# ADR-008 · 执行线程、事件和公开 API / Execution, events and API

状态 / Status · Proposed

## 执行模型

Coordinator 串行接受命令、推进 DAG、处理计时与资源、持久化状态。设备同步 I/O 通过有界 ThreadPoolExecutor 执行，初始最大并行数建议 4，可配置且受资源容量限制。一个 DeviceSession 始终只由当前获准的 Attempt 持有。Worker 回传带代际和 Attempt ID 的证据，Coordinator 决定持久迁移，丢弃已失效回报。等待设备可归还 I/O 执行容量，但事务与硬件保护继续保留。故障恢复优先级、等待公平性和执行预算见 [ADR-003](003-device-topology-and-resources.md)。

公开边界采用同步命令提交、快照查询和可增量读取的事件序列。拟提供验证/审批计划、幂等提交 Run、按 Run/Task 请求暂停、恢复、取消待执行、明确申请 Abort、读取快照/事件及查验阻塞原因。命令携带 Plan Digest、作用域、操作者和幂等键。相同键作为同一调用返回已有结果，输入改变时产生冲突。返回稳定机器代码和结构化上下文。设备写入权限始终在 Host 或未来 Agent 核对。

## Qt 投影

`DeploymentEvent` 版本化，并携带 `run_id`、可空的 `task_id/job_id/attempt_id`、Run 内递增 sequence、kind 和 payload。关键状态、意图、资源待定原因与硬件证据先持久化再向 UI 投递。重连时用同一游标读取快照后事件，按 `(run_id, sequence)` 去重，检测断档并重新载入。高频进度可单独限流和合并，UI 初始刷新目标 5–10 Hz。关键事件不得被合并、覆盖或丢失。

Studio 将设备任务与资源状态投影到 Qt Model，使用消息桥将后台结果送入 UI 线程。任务列表呈现阶段、进度、等待的资源以及持有者。单任务 Pause 仅在协议允许的检查点生效。首版保留活动部署期间的项目切换约束，关闭窗口经 Host 协调退出和恢复状态。后续 Agent 独立管理生命周期，客户端掉线继续依照已登记工位策略运行。

## English decision

One coordinator serializes scheduling and journal decisions. Bounded workers own device I/O for individual attempts, with stale evidence fenced by generation. Clients submit scoped commands and consume a resumable event stream. Qt coalesces display updates while durable intent, evidence and state transitions retain their ordered history.
