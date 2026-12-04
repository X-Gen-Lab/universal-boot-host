# 测试矩阵与验收 / Qualification matrix

## Phase 0 实际验证 / Evidence collected in Phase 0

2026-12-04。重新核对四仓 `main`、Studio 锁文件、Core gitlink、Host 包元数据与测试入口。使用干净检出的 `c43177a`、其 BearSSL 子模块和 CMake 4.5.1 重建文件型 `uff_native`。Linux 用 Python 3.12.14 和匹配的 RC4/RC3 SDK 依赖运行基线测试。

```sh
# From the pinned Core checkout
git submodule update --init ext/bearssl
cmake -S . -B build-native -DUFF_BUILD_NATIVE=ON
cmake --build build-native --target uff_native --parallel 4
export UFF_NATIVE_TEST_BINARY="$(pwd)/build-native/ports/native/uff_native"

# From the pinned Host checkout with matching SDK dependencies installed
python -m unittest discover -s tests -v

# From the pinned Studio checkout with matching SDKs and Qt installed
QT_QPA_PLATFORM=offscreen python -m pytest -q tests --junitxml=studio-results.xml
python scripts/check_results.py studio-results.xml
```

| 证据 | 结果 |
| --- | --- |
| 本地 Host unittest | 27 项通过，零跳过。含 Native 重连、丢失响应、旧进程与事务恢复 |
| 本地 Studio pytest | 27 项通过，零跳过。含四策略、Fleet、PTY、Qt 和真实主机进程退出 |
| 已归档 Host CI | 两组 Linux Python 3.11/3.13，固定 Core RC1 制品。[Host RC4 CI](https://github.com/X-Gen-Lab/universal-boot-host/actions/runs/47132071875) |
| 已归档 Studio main CI | 六组通过。Linux/macOS 各 27 项 × 2，Windows 13 项 × 2，共 134 次软件测试执行，另有 SDK 重建。Windows 覆盖桌面、制品、运行时和 TCP 测试对端。[Studio main CI](https://github.com/X-Gen-Lab/universal-boot-studio/actions/runs/47140481610) |
| 物理 HIL | 当前无接入实板。NUCLEO-F103RB 五项、STM32F407G-DISC1 八项工单待执行。[HIL 工单](https://github.com/X-Gen-Lab/universal-boot-studio/releases/download/v0.1.1/hil-work-orders.zip) |

下列多设备调度、持久资源和真实互锁用例为后续阶段的验收目标。

## 后续测试矩阵 / Future qualification

| 层 | 验收契约与记录 |
| --- | --- |
| L1 · Domain | 拒绝所有无效引用、重复 ID、环。覆盖合法/非法状态迁移、摘要固定向量与审批失效，并发提交、命令幂等、旧 SQLite/JSON 迁移、失败保留原记录及重启 |
| L2 · 资源和调度 | 使用 Fake Clock、Fake Executor、屏障及持久化故障注入点。覆盖原子申请、同设备/总线互斥、独立链路并行、S/X 冲突、容量、老化、跨进程和项目、异常回收租约、代际失效 |
| L3 · Core Native | C 设备、文件 Flash、独立进程及兼容版本。四策略、同 txn 恢复、阶段分隔、全体 READY 屏障、最终回读和故障隔离。记录 Core、SDK 与设备配置 |
| L4 · Qt 与 CLI | 安装制品上的 GUI/CLI 联合验收。并发事件按 ID 路由，快照游标增量及重放、双语、独立暂停、阻塞原因、项目和关闭行为。CLI 与 UI 共享物理所有权 |
| L5 · 物理 HIL | 实际板卡、工位和硬件诊断。覆盖掉电、通信、复位及安全/电源状态，记录板卡、固件哈希、工位配置代际、授权、物理波形和实际读回 |

按 4、8、16、32 台模拟设备递增，记录种子、共享布局、故障位置和实际并行度。通过条件为零同设备并发写入、零错误目标写入、零资源冲突、零错误解除和零隐式新建事务。有可用资源的无故障分支应全部完成。事件可重建。Qt 响应 P95 小于 100 ms 是初始目标，测试前固定机器、Run/Task 数、进度频率与采样方法。

## 最小故障注入 / Failure injection

- 在提交计划、派发和提交租约之后以及 I/O 前分别退出，验证激活中的物理事务继续保有所有权。
- 分别对 BEGIN、WRITE、END、ACTIVATE 和 REBOOT 注入发送前退出、执行后 ACK 丢失、观测落盘前退出。验证同事务协调、读回进度与复位歧义阻塞。
- 在安装、TRIAL、APP 确认前触发失联、端点变化与超时。验证实际绑定、会话释放、安全预约、失败传播及 Worker 可用。
- 全体 READY、部分已确认、互锁状态失联、整个产品最终读回后以及 release ACK 丢失时注入中断。验证后继阻断、持锁、替代发布和跨项目恢复。
- 注入串口别名、共享网关、同设备多端点、同一设备两条旧记录、未知库版本及备份回退。观测矛盾时阻断写入并可解释原因。

## 现场合格边界 / Physical acceptance

实际 MCU 掉电、多板并行、供电稳定性、CAN Bus-Off 与负载、BLE 干扰、多串口 USB、拔插重绑定、机器人动作禁用、独立 PLC 保持、生产节拍和真实混合版本均待工位验证。先在隔离单板工位收集证据，再进入具备独立安全保障的整机工位。

Phase 0 reran the Linux Host and Studio baselines with 27 passing tests each. The existing Studio main run passed six platform combinations. The new scheduler and hardware evidence requirements above apply to later phases.
