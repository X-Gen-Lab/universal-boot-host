# ADR-004 · 持久化权威与迁移 / Store authority and migration

状态 / Status · Proposed

## 持久化责任

| 权威 | 内容 |
| --- | --- |
| Core 和硬件 Provider | 设备事务、运行镜像、实际供电与物理互锁证据 |
| Station Store | 当前执行计划封存副本与确认、Run、任务、依赖和执行记录、活动 DeviceJob 和 transaction、资源/所有权、危险预约、互锁意图与记录、发布高水位、顺序事件 |
| Project Store | 制品及历史计划、运行记录的投影、报表、项目元数据、UI 设置 |

Station Store 存储位置由工位主管理者管理，跨项目共享。0.3 为单机、本地磁盘 SQLite WAL、开启外键与同步 FULL，外加 OS 工位域锁。资源域由物理共享关系划分。Station Store 只允许有效代际的 Coordinator 写入。Project Store 继续拥有制品，活动 Run 对其所需摘要保留可恢复的快照或固定引用。若无法重取并核对相同字节，阻塞恢复并保留所有权。

原子边界如下。

1. 提交 Run 时，在 Station Store 内封存计划和审批，写 Run、DAG 及首个事件。
2. 派发时，原子写入资源和所有者变化、Attempt、任务状态、设备事务意图及顺序事件。提交后再发有副作用的命令。
3. 观测时，原子写入设备/互锁证据、阶段、保留或解除资源的决定和事件。
4. 独立将已提交的 Station 事件投影到 Project Store，按 `(run_id, sequence)` 幂等补发。每个投影用一个本地事务保存进度和游标。投影失联时仍可从 Station Store 重建。

设备状态与本站数据库无法原子同步。进程崩溃后恢复必须以外部观测核对日志，相关合同见 [ADR-005](005-ownership-intent-and-recovery.md)。

## Schema 与接管

从 Phase 1 建立明确的 schema 版本和逐版本迁移。持有单写锁并关闭旧写入入口后迁移。用复制或 SQLite backup 获取可验证备份，拒绝未知前向版本，迁移需可重入且将版本号和数据变更一起提交。数据库权限限制在工位拥有者。越权打开、数据库损坏或恢复来源不能证明为同一工位时，禁止派发实机写入。

旧 `RuntimeStore` 单设备记录和 Fleet JSON 先保留原件。切换时按项目/工位导入历史和活动事实，去重并记录旧来源、原始 Job 与事务号、摘要、序号、发布高水位和旧互锁证据。发现重复所有者、待恢复记录缺失或工位身份无法确定时将工位置于待人工核验。接管完成后旧记录只读，活动记录必须核对设备与硬件才能推进。曾执行过新写入的工位禁止用旧数据库备份直接恢复写权限。

## English decision

Station SQLite is authoritative for active deployments, including ownership, safety intent and anti-replay state. Project records are idempotent projections and remain independently browsable. A durable commit precedes device effects. Versioned migration preserves source journals and never resolves conflicting active ownership by guessing.
