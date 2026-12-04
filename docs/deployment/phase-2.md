# Phase 2 · 资源仲裁 / Resource arbitration

`uff_host.resources.arbiter.ResourceArbiter` 在同一 Station Store 协调域内登记物理资源。多个项目共用同一数据库、规范设备键和本机 Coordinator 文件锁。总线以接口独占，独立链路可同时申请。S/X 和容量请求都按整组原子取得。等待记录保留阻塞资源、持有者和到期时间，以老化和有界预约推进旧请求。

Coordinator 接管时递增代际，回收执行租约。设备事务所有权和危险预约保存在 SQLite，跨 Worker 和进程保留。恢复时必须以原 Job 所有者取得匹配资源。解除调用记录调用方提交的证据引用，工位和设备对账由后续执行器接入。紧急停止和真实物理互锁由独立工位安全系统负责。

Schema V2 原子扩展 V1。当实际写入入口统一切换到同一协调域后，才能用分层资源合同替代 RC4 的 `Station.write_session` 站级保护。Phase 2 的验收通过离线协调器及子进程断点完成。

```sh
python -m unittest discover -s tests -p test_resource_arbiter.py -v
```

The arbiter grants all claims atomically, persists device ownership and hazard reservations, and fences execution leases by coordinator generation. Scheduling consumers supply a stable owner and canonical resource IDs for a single physical coordination domain. Legacy device writers retain their existing station lock until managed cutover.
