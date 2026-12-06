# ADR-003 · 设备、端点、拓扑与资源 / Devices, endpoints, topology and resources

状态 / Status · Proposed

## 设备和工位

- **DeviceRef** 含 `station_id`、`unit_id`、`device_id`、role、硬件修订及身份依据摘要。role 是工位角色。Endpoint 是带传输参数的访问路径，同一设备可拥有多个端点。Device ID 初期是受管站点中登记的物理绑定标识。INFO 的组件与产品字段仅证明配置匹配。跨端点或拔插后的自动重新绑定须能证明同一设备，否则要求停机核验。
- **Topology** 固定版本与配置摘要。分别描述通信路径与网关、供电上下游、独立安全域、发布及运行版本依赖。每种需要写入的操作声明影响域，例如网关复位影响子网或 Power 激活影响下游供电。影响未知或缺少可验证反馈时禁止该实机操作。
- **Resource** 以工位协调域内规范键标识。登记独立设备键、传输、共享总线、供电、安全、夹具、编程器和执行容量。共享物理资源的多个工位 ID 使用同一 Coordinator 和同一资源键。串口别名、切换到 Boot 的地址、两个 TCP 名称共享网关等，由登记拓扑映射后再仲裁。
- **ResourceClaim** 为 `(resource_id, mode, units)`。Exclusive 与任意其他占用冲突。共享电源稳定占用 S 可共存，变更 X 排斥 S/X。容量资源必须将总独占单位限制在声明容量内，且 Exclusive 排斥全部容量占用。每个资源注册时固定可用模式，拒绝混用未定义的组合。CAN 初期以物理总线独占，包含 CAN FD。复用总线前需独立验证解复用、ACK 和最坏时延。

## 仲裁合同

Coordinator 一次取得完整资源集合。申请有冲突时保留稳定等待原因、当前持有者和等待开始时间，任务进入 WAITING_RESOURCE。失败申请不获得任何资源。派发事务原子提交需持有的所有资源、Attempt 和意图。安全条件、锁的世代和临时观测在真正写入之前仍需核验。

初期采用有界恢复优先级、等待老化和按资源有界预约，防止新任务持续插队。等待超出计划窗口后进入明确的阻塞，保留当前物理所有权。安全阻塞不可因等待时间而解除。验收时使用 Fake Clock 证明有限租约释放后旧请求可进入，并证明有活跃危险预约时停止推进。

例如底盘 Prepare 占用 `device/chassis X + bus/can0 X + power/main S + worker 1`。Power 重启占用其设备键和 `power/main X`，还需其端点和恢复带宽。只要底盘仍处于脆弱阶段，Power 重启就等待。Worker 完成不自动解除该保护。

## English decision

Device identity, communication endpoints and physical resources have independent IDs. Explicit topology maps aliases and shared domains before admission. Atomic resource acquisition supports exclusive, shared and capacity claims. CAN remains bus-exclusive. Aging and bounded reservations govern waiting without overriding physical holds.
