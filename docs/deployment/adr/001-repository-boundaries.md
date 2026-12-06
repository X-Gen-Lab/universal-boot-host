# ADR-001 · 四仓职责 / Repository boundaries

状态 / Status · Proposed

## 决策

| 仓库 | 责任与变更边界 |
| --- | --- |
| Core | Flash、线协议响应、设备事务、候选验证、APP 本地确认和板级恢复。通过明确的设备协议合同提供证据 |
| Tools | UFI/UFR 构建、摘要、签名、约束验证与确定顺序。提供调度器消费的已验证制品描述 |
| Host | 组合 Planner、Scheduler、DeviceExecutor、Recovery、Station Providers、Store。复用 `DeviceSession`、`Client.prepare`、`check_result` 所依赖的事务语义，必要时提炼共享原语 |
| Studio | 项目管理、操作授权入口、计划显示、提交、监控及报告。以组合方式持有 Host 部署服务和制品服务，用 Host 发布的事件键更新 Qt 模型 |

依赖方向为 Studio 或 CLI → Host 应用层 → Tools 验证接口、Host 执行层与资源/存储接口 → 设备或工位 Provider。Tools 独立于 Host，Host 独立于 Qt。GUI、CLI、未来 Agent 使用同一个调度器。Core 的设备状态由实际协议查询提供。最终安全判定同时需要工位独立反馈。

0.3 初期保持既有入口可以在未接管的工位单独使用。启用调度器前，`uff-job`、Studio、`uff-update`、`uff-fleet` 的受管工位写路径都要经过同一协调域。固定设备访问权限，把端点直接写入限制在拥有工位的进程，或将旧 CLI 限制在专用的未受管工位。旧进程对设备的操作能力无法撤销时，工位保持不可接管。鉴于现有入口的锁范围不同，版本迁移与关闭旧入口须同时验收。

每个部署命令只接受确定的项目、工位代际、已注册拓扑和计划摘要。计划提交与设备状态投影只经 Host 接口。Studio 当前文件型互锁作为 Native 夹具保留。

## English decision

Core owns device effects and APP confirmation. Tools validates signed artifacts and release constraints. Host owns deployment, arbitration, recovery and station integration through one headless runtime. Studio and the CLI act through its public application API. Managed station cutover requires control of every mutating entry point, including raw legacy CLI access.

## 验收

至少用一个 Studio 客户端和一个 CLI 客户端测试同一设备所有权。Host 安装包与域测试在无 Qt 环境运行。对只读命令和原单设备入口验证允许范围，对受管端点直写验证确实被拒绝。
