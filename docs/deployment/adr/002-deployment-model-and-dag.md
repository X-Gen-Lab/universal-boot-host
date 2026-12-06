# ADR-002 · 领域模型、DAG 与状态 / Deployment model, DAG and states

状态 / Status · Proposed

## 不可变计划

| 对象 | 语义 |
| --- | --- |
| DeploymentPlan | 版本化值对象。含项目 ID、工位/配置/拓扑代际及摘要、设备绑定、制品摘要、已签发布摘要及序号、策略、危险许可、调度图与资源声明 |
| DeploymentRun | 绑定一个 Plan Digest 和确认记录的执行实例。Run ID 单独分配 |
| DeviceJob | 归属 Run 与 DeviceRef，保留制品/清单摘要、前置设备观测与持久事务号 |
| Task | 归属 Run，可关联一个 Job。包含操作类型、有类型的依赖、资源集合与结果证据 |
| Attempt | Task 的一次执行，具有独立 ID 与代际。重试追加 Attempt 并继承 Job 和 transaction |
| DeploymentEvent | Run 内严格递增序列，含 Run/Task/Job/Attempt 标识、事件类型和稳定载荷 |

计划摘要采用带版本的确定性编码和 SHA-256。Phase 1 合同先写测试向量。使用 UTF-8、固定字段语义、有序数组、按键排序对象、整数和明确单位。禁止重复键、浮点值、未知字段和运行时可变路径。对作为集合的依赖、资源按稳定键排序，对签名发布顺序保留原序。计划包含生成图与规划器版本，随机 Run ID、时间和操作员审批记录放在计划之外。审批绑定 Plan Digest、工位代际、授权主体和权限。若审批过期、计划改变或实际绑定偏离，暂停提交或副作用派发，重新核验。未经验证的 UFR 解析结果不进入计划。

## DAG 规则

编译时拒绝重复 ID、环、缺失设备/资源/前置节点、自依赖和不可能满足的容量需求。固定邻接关系和节点 ID 后提交。依赖边声明所需证据，例如 READY、已确认或版本满足。Shared CAN 等竞争只进入资源仲裁。Protected Fleet 保留既有发布顺序和 READY 屏障。若依赖签发后的设备或规则发生变化，以新计划重新审查。

```mermaid
flowchart LR
    V["解析/验签"] --> P["准入/观测"]
    P --> I["持久化事务意图"]
    I --> T["Prepare / Transfer"]
    T --> R["匹配 READY 读回"]
    R --> A["Activate"]
    A --> B["复位意图/协调"]
    B --> C["观察 APP 确认"]
    C --> F["最终镜像回读"]
```

节点可独立执行或等待，保有同一 DeviceJob。阶段间已完成的前置如果会受拓扑或设备变化影响，按当前证据重新检查。动态条件不成立时阻塞原任务。重建计划必须保留对未结束 Job 的明确处置。

## 三层状态

| 层 | 状态与关键迁移 |
| --- | --- |
| Run | CREATED → RUNNING。暂停停止派发并等待在途安全点，再进入 PAUSED。证据不足进入 BLOCKED。终态成功需要全部必要节点成功与整机最终证据。系统失败且仍持有互锁时进入 FAILED_HELD，保留恢复入口 |
| Task | PENDING → READY → WAITING_RESOURCE 或 RUNNING。RUNNING 可进入 SUCCEEDED、FAILED、WAITING_DEVICE、PAUSED、RECOVERING、BLOCKED_SAFETY。等待设备按计时重新观察，恢复只按证据推进。取消尚未开始任务或拒绝其必需前置时终止为 CANCELLED 或 SKIPPED，并记录原因 |
| DeviceTransaction | 以 Core STATUS/RESULT/IMAGE 为事实，保存 Host 观测和意图。TRIAL、INSTALLING、RECOVERY 各自按协议与设备能力处理 |

失败或 SKIPPED 不满足后继的成功依赖。独立分支是否继续取决于同一计划的失败隔离策略。每次持久状态变化附带事件和原因。

## English decision

A versioned canonical digest binds the immutable graph, station revision, devices, artifact identities and execution policy. Approvals bind that digest. Runs, device jobs, tasks and attempts each have independent identities. A retry creates an attempt on the same job and device transaction. DAG readiness requires typed evidence. Resource availability is evaluated at dispatch.
