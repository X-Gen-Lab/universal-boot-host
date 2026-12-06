# 分阶段实施与四仓发布 / Phased delivery and cross-repository releases

## 实施清单 / Change sequence

每个阶段使用独立 PR 和验收记录。运行时代码从 Host 开始。版本标识预期能力阶段。

| 阶段 | 主仓与交付 | 验收门槛 |
| --- | --- | --- |
| 0 · 架构 | Host。基线、ADR 001–008、验收和发布合同 | 审查状态权威、危险操作前置条件、入口与版本边界 |
| 1 · 领域与持久化 | Host。不可变 Plan、摘要向量、设备/资源引用、状态迁移、Station Schema 与旧库迁移 | 同输入同摘要。计划变更令审批失效。拒绝循环、缺失引用和非法迁移。原记录与恢复身份得到保留，现有设备升级路径通过回归 |
| 2 · Resource Manager | Host。原子批量资源、S/X、容量、持久所有权与危险预约 | 同设备、同 CAN、跨项目互斥，独立 UART 并行，饥饿边界与退出恢复通过。所有写入口统一之前保留旧的站级保护 |
| 3 · DAG Scheduler | Host。协调线程、有界执行、失败传播、暂停/取消/恢复和事件。使用 Fake Clock/Fake Executor | 确定性证明依赖、并行、异常、租约回收和重启。调度不接实机 |
| 4 · 阶段化 Executor | Host。提炼现有执行原语，统一单设备阶段和会话恢复 | 锁定 Native 与兼容 Core 上的故障注入通过。同事务恢复，旧 CLI 结果与设备确认回归。复位歧义阻塞 |
| 5 · Protected Fleet DAG | Host。用 Tools 已验证的顺序及签名约束编译图，必要时先验收相关底层合同 | 全员准入、READY 屏障、依序激活、全体确认和解除核验。通过跨项目竞争、部分成功、故障隔离和进程退出 |
| 6 · Studio 调度中心 | Studio。固定 Host SDK，再接 Command/Event Bridge、运行/资源表和计划、恢复及报告 | 多运行事件正确路由，双语界面。活动部署期间项目切换和关闭行为符合 Host 合同 |
| 7 · 机器人部署 | Host 和 Studio，必要时 Core。拓扑、Provider、工位控制器和 HIL | 先通过 Fake Provider 故障注入，再取得确切硬件、固件和配置上的实测安全与供电证据。按资格范围开放硬件操作 |
| 8 · 量产与 Agent | Host 和 Studio。ProductionRecipe、扫码、夹具、功能测试证据、Station Agent 和 MES | 多工位隔离、批次追溯、统一操作入口、软件和物理节拍。权限、安全审计、签名及安装包为 1.0 门槛 |

0.3 Alpha 对应阶段 1–3，Beta 以阶段 4–6 为主。0.4 对应机器人拓扑与物理资格。0.5 对应生产工作流与 Agent。

建议 `uff_host.deployment` 放领域模型、Planner、Scheduler、Executor 和 Recovery 调用层。资源与租约放在 `uff_host.resources`。拓扑和 Provider 接口放在 `uff_host.station`。Station Store 和迁移放在 `uff_host.persistence`。现有 `session.py`、`transport.py`、`update.py` 提供设备原语。模块移动和行为变化分步审查。

## 四仓协同升级 / Integration and rollout

1. **核对现行兼容目标。** 保留 Core RC1 发布版及锁定候选提交。记录各组合实际使用的四仓版本、制品哈希、Plan 与数据库版本和结果。Host CI 与 Studio CI 当前使用不同 Core 版本，两项均保留。
2. **按合同负责仓库优先。** Phase 1–3 可继续使用 Tools RC3 和原线协议。若要改变签名发布字段、并行激活授权、能力位或复位可观测性，先由 Tools 或 Core 定义版本和测试向量，再让 Host 通过能力探测和兼容测试启用。拒绝未知必须理解的字段和缺少证据的操作。
3. **发布 Host 候选 SDK。** 提供 wheel、摘要、源码出处和受支持的设备/Tools 版本。用发布制品运行旧事务迁移、旧发布包、新调度合同和 CLI 消费者测试。
4. **固定 Core 与 Studio。** Core 更新 SDK gitlink，通过跨版本与历史快照回放再固定组合。Studio 更新 SDK 版本及锁文件，核对相同 gitlink、供应制品与双语 UI。可用候选引用预验证，正式交付保留实际提交和测试记录。
5. **按协调域接管。** 冻结拓扑，关闭旧写入口，备份和迁移，重新核对活动事务与物理互锁，按已取得资格逐域启用。活动事务存在时，回退要求已验证的旧版读取与协调能力。缺少兼容保证时保持协调域保护，由受支持版本恢复原事务。

## English summary

Ship the domain and persistence first, then arbitration and a fake-executor scheduler. Unify device stages and Protected Fleet before releasing the SDK for Studio integration. Validate topology and power/safety behavior per station before hardware activation. Retain deployed Core compatibility and record exact source revisions and wheel hashes.
