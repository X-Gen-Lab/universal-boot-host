# ADR-006 · 供电域与独立安全互锁 / Power domains and independent safety holds

状态 / Status · Proposed

## 责任与证据

| 合同 | 所有者和反馈 |
| --- | --- |
| Device Lock | Host 资源管理和持久设备事务所有权，保护受管写入 |
| Power Interlock | Host 维护共享或独占约束。工位控制器证明供电实际稳定或变更完成 |
| Safety Interlock | 独立硬件或安全控制系统保持受维护保护，并证明实际安全状态 |

Safety Provider 的 `hold`、`observe`、`release` 对域和持有者操作。Power Provider 的观察和经批准的变更动作按域及设备路由。证据至少含工位/域标识、所有者和代际、维护反馈、供电/驱动禁止反馈、采集时间和可接受有效期。在受控派发之前、会话重连后、作用域发生变化后、解除之前，检查匹配的组合证据。部署方案声明 Provider 能力、允许动作、反馈条件和有效期。Provider 必须通过工位管理员注册，项目文件、UFR 与远端设备输入均不能注册执行器。

## 阶段约束

- 下载或安装会依赖供电稳定时，先取得 S 占用并读取工位电源反馈。危险预约跨 Worker 等待保持。变更或可能影响该域的复位需 X 占用，并证明当前不存在受影响设备处于脆弱阶段。对 Power 板无明确下游保持能力的操作按影响整个域处理。网关复位同理使用通信域映射。
- 受保护部署先记录获取意图，观察独立互锁及所有者，随后才允许副作用。继续前重新检查域、有效反馈和风险。若反馈丢失、过期、冲突或工位控制器状态未知，停止派发新的副作用，保留所有权和危险预约，交由独立安全系统维护安全状态并核验。
- 解除互锁需要发布合同已满足、全部目标最终读回、合法持有者、当前有效证据和明确的授权。先记解除意图，再调用 Provider。记录完成前必须读取实际解除证据。进程或界面退出、Worker 超时和网络断开均触发恢复或等待。物理 hold 的有效性由独立系统维持。
- Native 文件型互锁和 Fake Provider 允许故障注入。实机操作对板型、工位控制器、配置和相应操作分别授权，依赖物理资格证据。紧急停止由独立安全系统负责。

## English decision

Execution locks coordinate software access. Hardware feedback establishes actual power and safety state. Hazard reservations remain across worker and connection lifetimes. Missing, stale or inconsistent feedback blocks new effects. Hold release requires fresh cohort readback, valid ownership and independent confirmation.
