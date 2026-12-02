<!-- multica:dev-facts:ae201dd703b31f3be3c1f88f6388af9f4a2cf560db14c45caa9907246a90b9a5:01a23705-03d5-720e-973d-dc35ddbbd02b -->
## Dev 结果：按原生退修票 6151898565 逐项修复

- stage: `dev`
- head_sha: `621a303d66cb86d03814278b7c89b842a3ee232b`
- revision: `ae201dd703b31f3be3c1f88f6388af9f4a2cf560db14c45caa9907246a90b9a5`
- run_id: `01a23705-03d5-720e-973d-dc35ddbbd02b`
- 设计依据: `tsic/kos-design@c2c7345aea5ebb9b3a822f32172caf1b7e0d42f4`（kos-design#74 已合入）
- 与 `main@ea43170` 无冲突（本提交是其直接后继）。

### 逐项

| 原生票条目 | 处理 |
| --- | --- |
| 审计注解前缀、终态可归属 | `pkg/reference/audit.go` 按 `<webhook>/kos-reference-request` 后缀匹配；只接受 2xx（落库）与 4xx（最终拒绝），5xx、超时、缺失状态保持未知。部署清单挂载 `/var/log/kubernetes/audit` 并传 `-audit-log`。 |
| 应答结束 ≠ 持久化 | 同上；504 不再当作拒绝。 |
| 同名同引用不能清待定 | `resolve` 只在读取到引用者已不携带该边后，凭终态或更新的版本前提结算；对象的引用存在只增加阻塞，不清记录。 |
| 多目标写原子记录 | `Registry.Put` 改为整组写入（内存与 ConfigMap 各一次提交），部分失败不留半组。 |
| 卷删除定序 | `pkg/volume` 新增 `ReferenceRelease`，卷释放先经同一待定结算与存储引用扫描，再进入 claim 处理；`pkg/kernel/loops.go` 注入同一 gate。 |
| 准入调用身份与边界 | 公开 mux 不再挂准入路由；TLS 监听端点路径带进程令牌，路径不符返回 404。 |
| 预检确认实际选中 | `GateState` 将入口与进程渲染的规则、选择器、条件表达式、端点、失败策略、sideEffects、超时逐项比较；任一处不同按门不可用。 |
| CEL 与 Go 语义 | `matchConditions` 改为按引用边身份（group/kind/namespace/name）比较，保留边、仅刷新 basis、移除边都不选中；声明类按声明 group/kind 过滤。 |
| 同名第三方配置 | 更新前校验 `managed-by=kosd`，非本安装的同名配置不接管，门按不可用处理。 |
| 配置生命周期 | 监听绑定成功后才置就绪；类投影完成后写配置；停机先置未就绪并撤配置，再停监听。集群内用 Service 引用（`-webhook-service`），不再用 `.svc` URL。 |
| 占位归属与 202 终态 | 占位带计划身份标签，只采纳本计划同名占位；转正与失败终态都校验本次取得的 UID；占位保留除引用外的完整 spec，202 的 plan 引用逐条读回，保留项校验精确 basis。 |
| 提交前后错误映射 | 提交前目标读失败 → 503 `reference_gate_unavailable`；提交后运行内核明确回 webhook 失败 → 503 携带其状态消息，不再落到 502 `write_failed`。 |

### 实测（当前 head）

- `KUBEBUILDER_ASSETS=bin/envtest go test ./tests/... ./pkg/... ./cmd/... -count=1`：183 个包通过、0 失败。
- `go vet ./...`、`gofmt -l $(git ls-files '*.go')`：无输出。
- 验收：TC-191（依据、换对象、版本前进、引用者自身版本、合并补丁）、TC-192（四种不可用状态的创建无对象 + 保留边更新读回）、TC-193（两种入口、重启、未知终态、同名占用后释放、确认后放行、继续原请求）、TC-194（202 引用逐条读回、精确 basis）、TC-195、TC-196（KOS 对象停机时移除引用、三类第三方配置保留）、TC-197（控制面 503/409、直连 500/503、拒绝后无对象/无引用、恢复后成功）、TC-198。
- CI：CI_STATUS

### 未完成 / 边界

- `ADR-026` 的 DesktopEntry 写者（kos-dashboard 的声明与写入方）不在本仓：本仓按兼容声明接受旧形状，条目写入不带目标 UID/RV 时拒绝引用；写者迁移需在 kos-dashboard 交付，不能由 kosd 单方面完成。
- 审计终态的真实 apiserver 审计文件路径由单元测试（注解前缀与状态映射）覆盖；验收用例以运行内核终态模型驱动，未在 envtest 中接真实审计日志。
