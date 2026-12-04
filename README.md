# Universal Boot Host

通过设备公开的逻辑升级服务传输已签名镜像，读取持久化状态、恢复下载，并协调多块板的升级。连接时先查询能力、安装策略与有效进度。整机成功需要每个参与组件报告已确认的运行镜像。

## 安装

需要 Python 3.11 或更新版本。两仓源码可以直接安装进同一个虚拟环境，已构建的两个 wheel 也可离线安装。使用发布包验签时需要 OpenSSL 3，需要解密时安装制品工具的 `crypto` extra。

```sh
git clone https://github.com/X-Gen-Lab/universal-boot-tools.git
git clone https://github.com/X-Gen-Lab/universal-boot-host.git
python -m venv .venv
. .venv/bin/activate
python -m pip install './universal-boot-tools[crypto]' ./universal-boot-host
uff-update --help
uff-fleet --help
```

## 单设备

```sh
uff-update --tty /dev/ttyACM0 --baud 115200 status
uff-update --can vcan0 --tx-id 0x601 --rx-id 0x581 --mtu 8 capabilities
uff-update --tcp 127.0.0.1:7777 status
uff-update --ble DEVICE status
```

`--tty` 支持 POSIX 串口和暴露 TTY 的 USB CDC 适配器，`--can` 使用 Linux SocketCAN。BLE GATT 需安装 `python -m pip install "./universal-boot-host[ble]"`，并将 `DEVICE` 换成适配器实际报告的地址或 UUID。硬件端先订阅再写入，双方按协商 MTU 分片。设备端单独决定维护状态与写权限。[GATT 与线协议](https://github.com/X-Gen-Lab/universal-boot/blob/main/src/protocol/README.md) 多设备现场连接需要由部署方绑定到正确产品和受信的对端。测试还可通过 stdio 连接设备仓的 `uff_native`，它将 NOR 数据保存在文件里，进程重启后仍能续传。[设备仓与 Native 快速开始](https://github.com/X-Gen-Lab/universal-boot)

### 续传和确认

`uff-update --tty /dev/ttyACM0 --transaction 42 upgrade app.ufi` 可在主机或设备重启后用相同参数重试。Host 从设备报告的 `committed` 开始重新读取文件，再向仍在线的设备重发并核对 `received` 以内的未提交字节。相同签名清单和事务已经进入安装或试运行时，主机继续观察当前事务。设备记录的试运行次数决定是否还需要发送首次复位。

| `upgrade` 返回码 | 设备观测与后续操作 |
| --- | --- |
| 0 | 应用完成本地确认。状态和已确认镜像的清单摘要均匹配，JSON 中 `confirmed` 为 `true`。 |
| 3 | 正在安装、试运行或等待确认。激活后端口断开时 `phase` 为 `null`。重新连到同一设备并重跑原命令即可核实结果。 |
| 1 | 请求被拒绝、下载或通信失败，或该事务已经中止、回滚或失败。可结合 `status`、`result` 和错误信息诊断。决定再次安装同一候选时使用新的事务号。 |

`reset_acknowledged` 表示本次调用收到了设备的复位应答。`prepare` 仍可单独用于将签名镜像写入并验证到 READY。

## 多设备

`uff-fleet` 从已签包重建依赖顺序，锁住产品互锁，准备各设备，再依序激活。下游组件等待前置组件自检确认。编排器持久记录包身份和每台设备的阶段，重启时优先向设备查询；不兼容、失联及部分不可回滚时保持锁定并保留诊断。部署者提供现场安全锁、设备连接和电源约束。[发布与编排合同](https://github.com/X-Gen-Lab/universal-boot/blob/main/docs/reference/release.md)

```sh
uff-fleet release.ufr --deployment deployment.json --state fleet-state.json
```

## 开发

从两个项目已安装的虚拟环境中执行 `python -m unittest discover -s tests -v`。设置 `UFF_NATIVE_TEST_BINARY` 为 `uff_native` 的绝对路径时，套件还会在真实主机子进程、TCP 回环和文件型设备之间重放断线与丢包。CI 从固定摘要的设备 RC1 源码制品构建该程序。版本源为 `VERSION`，采用 SemVer 2.0.0，许可证为 MIT。

## Studio SDK

公共接口位于 `uff_host.api`、`uff_host.jobs` 和 `uff_host.runtime`。命令 `uff-job` 和 Studio 复用事务意图、恢复和结果核对。Host RC4 依赖 Tools RC3，安装时应同时提供两份对应的 wheel。

GitHub Releases 随版本提供 wheel、SHA256SUMS 和 provenance.json。构建使用标签对应提交的 SOURCE_DATE_EPOCH 和 pyproject.toml 锁定的构建后端，流水线比较两次独立源码导出的 wheel。

## 多设备部署架构 / Multi-device deployment architecture

[Phase 0 设计基线与 ADR](docs/deployment/README.md)记录领域模型、资源仲裁、持久化恢复、供电和安全互锁，以及各阶段的验收条件。

The [Phase 0 design records](docs/deployment/README.md) define the planned Host deployment engine, recovery contracts and cross-repository qualification.
