# Phase 1 · 领域模型与 Station Store / Domain and persistence

Host 通过 `uff_host.deployment.models` 提供不可变部署计划和执行值对象，通过 `uff_host.persistence.station.StationStore` 封存计划、审批、运行、任务、尝试和事件。现有 `uff-job`、`uff-update`、`uff-fleet` 的升级入口继续读取各自日志。新 Store 支持离线合同测试与后续调度集成。

- 计划 JSON v1 使用 UTF-8、键排序、紧凑分隔符和 SHA-256。设备、资源、任务、依赖、权限是按键规范化的集合。发布顺序按原序保留。计划校验包括 DAG、引用和容量。
- 以项目内幂等键封存已审批计划、任务和首条事件。审批约束摘要、工位配置代际、权限和有效期。操作员记录由调用方提供，现场身份认证在后续阶段接入。
- 任务通过独立 Attempt 执行状态迁移，所有关键状态变化写入有序事件。成功前置需要计划声明的证据类别。以原事务号记录意图。进程退出后，拥有新代际的协调方可标记旧 Attempt 待恢复。
- Station SQLite V1 拒绝未知 schema 和不同工位。所有迁移在单事务内提交。协议 uint64 事务号用八字节保存，覆盖 SQLite 有符号整数上界以上的合法值。
- `uff_host.persistence.legacy.import_legacy` 将已停止写入的 RC4 项目库和 Fleet JSON 作为只读来源。显式提供旧工位映射。可重复导入同一内容。历史记录、发布序号、互锁阶段和活动事务作为恢复依据保留。所有活动或无法确认归属的记录需要核验。

将旧站点置于隔离维护状态后可在干净目录执行离线迁移验证。为 SQLite 源生成一致快照时使用 SQLite backup API。Fleet 源文件需用停止旧写入后保存的原件。角色、端点别名和真实设备身份核验属于工位接管。导入结果中 `needs_review` 为真时要求对账。

```sh
python -m unittest discover -s tests -p test_deployment_domain.py -v
UFF_NATIVE_TEST_BINARY=/absolute/path/to/uff_native python -m unittest discover -s tests -v
```

The v1 plan digest binds a canonical graph and its station revision. Station Store records scoped approvals, idempotent submissions, task and attempt transitions, stable transaction intent and ordered events. Legacy RC4 SQLite and Fleet records can be imported for reconciliation while keeping the original journals intact. This phase exposes a headless persistence API. Hardware dispatch continues through the existing Host entry points.
