# ADR-007 · 部署合同与失败隔离 / Deployment contracts and failure isolation

状态 / Status · Proposed

## 两类合同

**Protected Fleet Deployment** 以已验签 UFR1、工位策略和发布高水位为输入。先核实安全 hold，完成全体准入后才可写入。所有成员达到匹配 READY 或已经核实等效确认，才开启 READY 屏障。激活保持 Tools 给出的确定顺序，前置成员符合签名版本约束且完成 APP 确认以后，才推进后继。未来若引入并行激活，必须先更新签名语义及兼容验收。读回全体清单、负载摘要、版本和确认结果以后才进入互锁解除。相同部署只允许对账，较低序号或相同序号但不同摘要拒绝。替代 held 部署需要授权、更高序号、覆盖已涉及设备以及证实可安全交接的静止状态。

**Maintenance Deployment** 为需停机的维护任务。允许 Direct 等会破坏现行镜像的操作，前置条件为独立安全措施、受控窗口、精确设备绑定、已验证的恢复路径和明确授权。此合同的实机启用取决于工位和板型资格。单设备现有的 Direct 确认行为作为迁移基线保留。

| 策略 | Protected Fleet 准入 |
| --- | --- |
| Direct | 拒绝 |
| Staging Copy | 仅在设备 CAPS 明确报告保留当前镜像且板级供电、回滚合同满足时允许 |
| Scratch Swap | 同上，同时验证实际安装和中断恢复 |
| A/B XIP | 同上，同时核验非活动槽及候选匹配 |

策略以实时 CAPS、工位资格和签名制品联合判断。Core 与实际 Flash 布局决定掉电和回滚语义，等候 APP 自己确认。一次 Fleet 部署可能部分成功，系统失败后记 FAILED_HELD。后续方案可选择前向修复、协议允许的回滚或授权替代发布。

## 操作与故障政策

| 操作或故障 | 调度决策 |
| --- | --- |
| 暂停/恢复单板 | 独立任务控制。到达安全点暂停，恢复前完成事务对账 |
| 暂停批次 | 停发新任务并等待活动步骤安全停止。保护继续有效 |
| 未开始的取消 / 活动事务 Abort | 取消只终止未派发节点。Abort 必须是独立、有授权且符合协议阶段的命令 |
| 机器人组件失败 | 停止相关依赖和受影响域，保持整机互锁。恢复与诊断可继续 |
| 独立产线夹具失败 | 隔离失败工位。无依赖且资源独立的合规分支按计划继续 |
| 共用电源反馈丢失 | 阻塞受影响域，保留持久预约 |
| 认证或策略失败 | 阻止相关部署，需可验证的修正或新审批 |
| 可恢复通信异常 | 有界重连与退避，先查状态。超出窗口进入可诊断阻塞 |

## English decision

Protected Fleet preserves the signed order, full-cohort admission, READY barrier, confirmation and final readback. Direct is reserved for qualified maintenance with explicit authorization and a recovery route. A failed member never advances dependent tasks or implicitly releases a system hold. Independent production fixtures can continue under an explicit isolation policy.
