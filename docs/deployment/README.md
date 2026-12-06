# 多设备部署架构基线 / Multi-device deployment baseline

**Phase 0 · 设计评审稿 / Proposed for review · 2026-12-04**

目标是以 Host 作为唯一部署协调器，通过 DAG 约束步骤顺序，通过资源仲裁判断实际并行度，并从设备和工位证据恢复同一事务。0.3 首先建立单机调度合同。机器人供电和安全互锁、量产及 Station Agent 分别进入后续阶段。

Host owns headless deployment coordination. Core owns device transactions and confirmation. Tools owns the signed release contract. Studio presents immutable plans, issues commands and projects events. The 0.3 design targets a single controlling host. Hardware qualification and production automation have separate gates.

## 核对基线 / Verified source baseline

| 仓库 | GitHub `main` 完整提交 | 制品或角色 |
| --- | --- | --- |
| Studio | [`2ea3638ca8be67ba5760562513990508f69c5e8f`](https://github.com/X-Gen-Lab/universal-boot-studio/tree/2ea3638ca8be67ba5760562513990508f69c5e8f) | 开发版 0.2.0.dev0。正式发布版为 [0.1.1](https://github.com/X-Gen-Lab/universal-boot-studio/releases/tag/v0.1.1) |
| Host | [`65d91679e39e1a57fffc6b824cadba434602f75b`](https://github.com/X-Gen-Lab/universal-boot-host/tree/65d91679e39e1a57fffc6b824cadba434602f75b) | RC4，依赖 Tools RC3 |
| Tools | [`725b8b160444912ac27a2ff9d6c75f51fb8444c9`](https://github.com/X-Gen-Lab/universal-boot-tools/tree/725b8b160444912ac27a2ff9d6c75f51fb8444c9) | RC3，UFI1/UFR1 |
| Core | [`c43177ab3271a664ec60bd893aa900c2a59b796b`](https://github.com/X-Gen-Lab/universal-boot/tree/c43177ab3271a664ec60bd893aa900c2a59b796b) | 联合验收源码，SDK gitlink 与 Studio 锁文件一致 |

[Studio SDK 锁文件](https://github.com/X-Gen-Lab/universal-boot-studio/blob/2ea3638ca8be67ba5760562513990508f69c5e8f/sdk-lock.json)固定上述三个依赖提交、两个 wheel 摘要和 BearSSL 提交。Host 的公开 Python 入口是 `uff_host.api`、`uff_host.jobs` 和 `uff_host.runtime`，命令行入口是 `uff-job`、`uff-update`、`uff-fleet`。Host 当前 CI 另外用固定摘要的 **Core RC1 发布源码**测兼容性。Studio 联合 CI 使用表中的 **Core c43177a**。两个覆盖项分别记录。[Host 工作流](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/.github/workflows/test.yml) · [Studio main CI](https://github.com/X-Gen-Lab/universal-boot-studio/actions/runs/47140481610)

## 当前差距 / Observed gaps

| 当前源码合同 | 调度架构需要补齐 |
| --- | --- |
| Studio 的 `TaskController` 具有一个活动 worker、一条 FIFO 和一个暂停 Event。Window 只有一份预检和一组进度条 | 多 Run/Task 事件键、按设备控制。Qt 保留本地后台操作并投影 Host 状态 |
| `Services` 继承 Host `DeploymentService`。Window 可以替换其 `station`。项目切换受当前 worker 约束 | 使用组合关系，提交时冻结工位拓扑、项目、策略和制品摘要。阶段 6 保留活动部署期间的项目切换限制 |
| `Station.write_session` 持有整个 `fleet/<instance>` 排他锁，再持有端点锁。`uff-update` 直接驱动 Client，`uff-fleet` 有自己的站点输入和文件锁入口 | 切换前清点所有写入入口，统一交给 Station 协调。端点冲突、跨项目事务所有权、共享域独立建模 |
| `RuntimeStore` 的 `pending` 索引仅覆盖单库和资源键。启动发现无人持锁的 running 会标记 interrupted | Station Store 保存跨项目持久所有权。进程退出后按设备、策略、互锁与阶段重新观察并恢复 |
| `DeploymentService.run` 遇到已有 `reboot_intent` 转为查询。低层 `Client.upgrade` 和 Fleet 可检查 INSTALLING / TRIAL 且 attempts 为零 | 统一复位证据及崩溃窗口合同，明确何时允许发首次请求、何时保持等待或人工核验 |
| Fleet 按 UFR1 解析出的确定顺序串行推进。整组准入、准备、确认回读和互锁是既有合同。JSON 中的 HELD/UNLOCKING 是 Host 记录 | 同一 Planner/Scheduler 管理阶段，保留 UFR1 顺序和 READY 屏障。真实 hold/release 由独立工位反馈证明 |
| INFO 提供厂商、产品、组件、硬件修订和 Boot 版本。CAPS 有下载保护、回滚、续传标志 | 以受控工位绑定识别物理设备，跨端点或拔插重绑定需匹配核验依据。认证唯一身份单独验收 |

[Host API 与锁](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/api.py#L77) · [单设备 Job](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/jobs.py#L34) · [RuntimeStore](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/runtime.py#L32) · [Fleet](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/fleet.py#L105) · [DeviceSession](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/session.py#L43) · [Transport](https://github.com/X-Gen-Lab/universal-boot-host/blob/65d91679e39e1a57fffc6b824cadba434602f75b/uff_host/transport.py#L111) · [Studio runtime](https://github.com/X-Gen-Lab/universal-boot-studio/blob/2ea3638ca8be67ba5760562513990508f69c5e8f/uff_studio/runtime/task_controller.py) · [Studio Window](https://github.com/X-Gen-Lab/universal-boot-studio/blob/2ea3638ca8be67ba5760562513990508f69c5e8f/uff_studio/window.py#L445)

## 依赖方向 / Dependency direction

```mermaid
flowchart LR
    Studio["Studio · Qt"] --> API["Host · Deployment API"]
    CLI["Host CLI · future Station Agent"] --> API
    API --> Planner["Planner"]
    API --> Coordinator["Coordinator · Scheduler"]
    Planner --> Tools["Tools · verified UFI/UFR"]
    Coordinator --> Store["Station Store"]
    Coordinator --> Arbiter["Resource Arbiter"]
    Coordinator --> Executor["Device Executor · Recovery"]
    Executor --> Session["Host session · transport"]
    Session --> Core["Core · Boot and device APP"]
    Coordinator --> Station["Station safety/power providers"]
    Store --> Project["Project projection and report"]
```

## ADR 索引 / Decision records

| ADR | 合同 |
| --- | --- |
| [001](adr/001-repository-boundaries.md) | 四仓责任、入口和依赖方向 / Ownership and entry points |
| [002](adr/002-deployment-model-and-dag.md) | 不可变计划、领域模型、DAG 与状态 / Plans, identity and states |
| [003](adr/003-device-topology-and-resources.md) | 设备、端点、拓扑与资源 / Device and resources |
| [004](adr/004-station-and-project-stores.md) | 双 Store、事务边界、迁移 / Store authority and migration |
| [005](adr/005-ownership-intent-and-recovery.md) | 所有权、意图、观测、恢复 / Ownership and recovery |
| [006](adr/006-power-and-safety.md) | 供电保护、安全互锁与独立反馈 / Power and safety evidence |
| [007](adr/007-deployment-contracts.md) | Protected Fleet、Maintenance、失败隔离 / Deployment contracts |
| [008](adr/008-threading-events-and-api.md) | Coordinator、线程、事件与 API / Execution and events |

用 [阶段实施与跨仓交付](implementation.md) 划分后续 PR，用 [测试和验收](qualification.md) 核对本轮结果与后续门槛。所有 ADR 均为 Phase 0 评审稿。职责、持久化权威与安全合同评审通过后，阶段 1 才开始修改运行时代码。

The [implementation plan](implementation.md) orders subsequent PRs. The [qualification matrix](qualification.md) records baseline evidence and future gates. Approving these ADRs gates runtime changes in Phase 1.
