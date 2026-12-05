# Phase 5 · Protected Fleet DAG

## 执行合同 / Execution contract

Host 读取并验签 UFR1，使用 Tools 返回的整机成员顺序编译不可变计划。计划固定 UFR 文件摘要、签名发布序号、拓扑、工位配置、设备身份和危险操作权限。每次派发重新核对制品及签名约束，并根据验签结果重建预期 DAG。被修改的任务依赖会使计划失效。

1. 在工位独立观察到整机 hold 后进入全员准入。Direct 和无法在 Prepare 保留现有镜像的成员不进入受保护部署。
2. 全部准入后才准备候选镜像。独立的 Native 端点可并行 Prepare。全体 READY 或已有等效的确认回读才允许激活。
3. 激活采用 Tools 返回的发布顺序。前一成员的 APP 确认和回读成功后，才推进下一成员。设备所有权和供电预约一直保留到全组解除。
4. 重新连接并核对全组身份、RESULT、IMAGE 及同一事务。先提交 `UNLOCKING` 和完整回读证据，再请求解除。只有观察到对应释放标记后，才提交 `COMPLETE` 并清理所有权。收到不确定响应时再次核对全组和 Provider 证据。
5. 部分成功或失败时阻止后继激活。保持互锁和未完成的设备所有权。更高序号的替代发布须明确授权、覆盖全部先前成员、保持一致的拓扑并证明已到设备静止阶段。文件型 Provider 原子转移 hold 所有者。接管记录保存原、新 Run 的关联与实际观察。

Station Store V4 保存工位权威令牌和签名发布高水位。跨项目重复提交同序号或更低序号会被阻塞。重新附加原 Run 使用其固定项目和制品。首次启用 Native DAG 时，在工位持锁下读取既有 COMPLETE 日志的高水位并写入受管标记。未完成的旧 JSON 日志需先对账。新版的既有 Station 和 Fleet JSON 入口检查受管标记。部署方须避免用旧版或原始直连 CLI 绕过同一工位的受管入口。

## Native CLI

`uff-job` 支持 `fleet-plan`、`fleet-run` 和 `fleet-resume`。用 `uff-job import` 导入已签 UFR1。下例的路径指向已注册的文件型工位与私有测试目录。

```sh
uff-job --workspace "$PROJECT_FOLDER" --station "$STATION_JSON" --native "$NATIVE_BIN" \
  fleet-plan "$UFR_SHA256" --project "$PROJECT_ID" --revision 1 --interlock-file "$HOLD_JSON"

uff-job --workspace "$PROJECT_FOLDER" --station "$STATION_JSON" --native "$NATIVE_BIN" \
  fleet-run "$UFR_SHA256" --project "$PROJECT_ID" --revision 1 --interlock-file "$HOLD_JSON" \
  --station-store "$STATION_DB" --approve-plan "$PLAN_SHA256" \
  --operator "$OPERATOR" --request-key "$REQUEST_ID" --approved-until "$EXPIRY_UNIX"

uff-job --workspace "$PROJECT_FOLDER" --station "$STATION_JSON" --native "$NATIVE_BIN" \
  fleet-resume "$RUN_ID" --project "$PROJECT_ID" --revision 1 --interlock-file "$HOLD_JSON" \
  --station-store "$STATION_DB" --resume-task release --evidence "重新读取设备和 Native 互锁"
```

`fleet-run` 接受后立即向 stderr 输出 Run ID，最终在 stdout 输出 Run、Fleet 和各任务状态。退出码 0 表示完成，3 表示仍等待、阻塞或整机失败，1 表示输入与入口错误。恢复选择实际处于待核验或暂停状态的任务，沿用原 Run 与当前仍有效的审批。

## 软件验收 / Software qualification

```sh
UFF_NATIVE_TEST_BINARY=/absolute/path/to/uff_native python -m unittest discover -s tests -p test_protected_fleet_dag.py -v
UFF_NATIVE_TEST_BINARY=/absolute/path/to/uff_native python -m unittest discover -s tests -v
```

原始记录覆盖并行 Prepare、签名顺序、跨项目防重复、管理标记、批次失败保持 hold、高序号受控替代、激活后真实进程退出和解除应答丢失。Native 文件互锁用于验证软件合同。现场工位电源与独立安全反馈仍需 HIL。

## English summary

The Host compiles a signed UFR into a protected deployment graph. All members are admitted and prepared before signed-order activation. Every member must confirm and pass a fresh final readback. Station Store records the release watermark, supersession and unlock intent. The Native provider preserves and observes ownership across restarts. The new CLI supports plan approval and explicit recovery.
