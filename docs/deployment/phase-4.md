# Phase 4 · 阶段化设备执行 / Staged device execution

`uff_host.deployment.executor.NativeDeviceExecutor` 通过现有 Host Client 执行文件型 Native 部署。它接入 Station Store 和 DAG Scheduler，分步准入、准备、激活、复位与回读。每个阶段从计划重取并验证制品快照、工位配置、公开密钥、设备身份与策略，重建独占通讯会话。Direct 策略需明确维护授权。

## 执行合同

| 阶段 | 输入与结果 |
| --- | --- |
| Admit | 固定工位配置和拓扑摘要，核对目标、制品和设备能力，保存原始设备观测。一次性绑定设备 transaction，并在同一 SQLite 提交获得持久设备所有权和供电预约 |
| Prepare | 先记录意图，使用 Host Client 的原始 BEGIN、WRITE、END 与 committed offset 逻辑。匹配原事务和镜像并读到 READY 后才满足下一阶段的依赖 |
| Activate | 重新验证原事务和签名镜像。记录激活意图后调用现有 RPC。连接中断后通过设备阶段判断是否已激活 |
| Reset | 复位前提交一次性意图。重新连接后根据实际状态判断。若意图已存在且设备仍可能等待首次复位，任务进入 BLOCKED，保留所有权和预约 |
| Confirm | 观察 APP 本地确认，沿用 Host RESULT 和 IMAGE 校验。读回版本、清单及负载摘要等相符后持久化结果，并同步清理持久所有权。试运行或等待设备释放 Worker |

设备 Worker 的意图、观测和所有权变更由 Coordinator 按活动 Attempt、代际和租约校验后写入。提交完成后 Worker 才允许发出相应操作。紧急关闭时，调度器要求 Worker 协作暂停并完成在途提交。恢复使用相同 DeviceJob 与事务号，按新设备观测继续。

Native 协调器整个运行期间持有原有的站级写锁，阻止同工位的旧 Station 与 Fleet 写入。每个任务按端点锁提供独立会话。两块独立 Native 设备的准备阶段可实际并行。实机端点接管、旧的原始直连 CLI 权限收口、经过认证的物理身份、真实供电反馈和 Protected Fleet 的 READY 屏障属于后续验收工作。

## 软件验收

```sh
UFF_NATIVE_TEST_BINARY=/absolute/path/to/uff_native python -m unittest discover -s tests -p test_device_executor.py -v
UFF_NATIVE_TEST_BINARY=/absolute/path/to/uff_native python -m unittest discover -s tests -v
```

验收使用四种策略、独立文件型 Flash、保活 C Native 进程内的回复丢失和真实 Host 进程退出。保活 fixture 让 Host 重连而设备继续运行，用于区分丢失 ACK 与实际设备复位。Native 测试覆盖软件事务及并发证据。

## English summary

The Native executor attaches a staged device workflow to the existing scheduler and Host client. The coordinator commits transaction ownership, hazard reservations and side-effect intent before workers proceed. It resumes the original transaction on reconnect, blocks ambiguous resets and releases ownership after APP confirmation and image readback. Independent file-backed endpoints can prepare concurrently under a single legacy station write scope.
