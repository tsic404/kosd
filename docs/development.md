# kosd 开发与测试

本页覆盖源码布局、构建入口、测试与覆盖率口径。用例迁移、逐条去向和取证记录在仓库根目录的[TESTING.md](../TESTING.md)，不在此重复。

## 布局

| 路径 | 内容 |
|---|---|
| `api/` | KOS API 组标识、十类内核对象的封闭集合、双版本 scheme |
| `api/v1alpha1/` | 第一版对象类型与状态形状 |
| `api/v1beta1/` | 第二版对象类型；与 v1alpha1 同结构，是存储版本 |
| `config/crd/` | 由 Go 类型生成的 CRD 清单（`make generate`） |
| `pkg/markers/` | C-02 归属标记的键、载体与校验 |
| `pkg/abi/` | ABI 自检：kind 集合、作用域、双版本同结构、无 webhook |
| `pkg/state/` | C-07/C-08 状态轴：`Reconciled` 三值、失败条件与健康聚合 |
| `pkg/reconcile/` | C-06 通用调和循环：去重工作队列、单轮时间预算与指标 |
| `pkg/controlplane/` | 控制面 HTTP 面：资源路由、投影、统一错误包络、计划请求、日志与事件读取 |
| `pkg/write/` | 写入路径：C-03/C-04 写入者分配表、准入判定、服务端合并提交与 409 冲突 |
| `pkg/app/` | C-11/C-32/C-33/C-34/C-35 应用域：配置结构、翻译模板、能力比较、生命周期、升级回滚、漂移策略与动作记录 |
| `pkg/identity/` | 账号与会话：本地账号、锁定计数、一次性口令、会话边界与失效、自身数据库与每日导出 |
| `pkg/adoption/` | 归属动作：接管、释放、放弃与接管前的不可变快照 |
| `pkg/discovery/` | C-25 发现适配器运行：按声明的类别与范围只读上报，多来源索引 |
| `pkg/device/` | C-37 越界校验、陈旧与回收，以及设备视图与可分配推导 |
| `pkg/serial/` | 调和循环之外显式写入动作的按对象串行门（调和轮次由 `pkg/reconcile` 串行） |
| `pkg/volume/` | C-38/C-39：卷的声明、绑定观察、扩容预检与删除保护 |
| `pkg/migration/` | C-40 卷迁移：六阶段状态机、目标声明与步骤 Job、回滚点与失败记录 |
| `pkg/endpoint/` | C-43 至 C-46：五种入口形态、唯一性台账、应用反查、证书状态与组件依赖边 |
| `pkg/extension/` | C-16 至 C-20/C-28/C-29/C-48：包摘要、声明、十类贡献、依赖激活、可见性投影、停用与卸载（数据保留、遗留清单）、框架版本兼容与升级预检、贡献类控制器与删除受阻门 |
| `pkg/apps/` | C-73 窗口应用投影：已安装组件声明的 `App` 清单、所属扩展、组件、阶段与包摘要；只读，随组件出现与消失 |
| `pkg/settings/` | C-23 设置域投影：当前值、来源、修改入口与不可修改原因 |
| `pkg/catalogue/` | C-24 目录来源：条目结构、摘要校验、定义同步与来源缺失的升级路径 |
| `pkg/access/` | C-59/C-60 判定：可见性谓词、角色写权限、所有权与跨所有者引用，扩展对象按声明授权 |
| `pkg/backup/` | C-41/C-42 数据保护：策略调和与计划触发、失败域拒绝、四类基线项的全量计算、恢复到新实例与演练比对；复制与摘要交给工作进程，调和轮只观测结果 |
| `pkg/install/` | C-15/C-54/C-58：控制面工作负载、对象定义与权限的渲染与应用；安装窗口的写入者归属判定与审计读取、注入失败与回滚。安装、卸载、救援与自身升级流程由 `tsic404/kosadm` 交付（ADM-C-54、ADM-C-55） |
| `pkg/maintenance/` | C-65 节点维护四步：预检（受影响的 node-local 应用与卷、预计停机时长、不可判定项）、摘除、停止与驱逐、恢复；摘除按集群维护窗口策略判窗（SETTINGS-C-72），窗口外拒绝并给出下次开窗时点；不可调度字段由 API 进程按 C-04 写入，审计记 `maintain`/`restore` 一对，驱逐只走运行内核的驱逐接口 |
| `pkg/upgrade/` | C-55 平台升级：预检（受影响应用、停机时长、健康异常应用数、不可判定项）、摘除与驱逐的编排、以节点报告的目标版本为界恢复；无强制驱逐路径 |
| `tests/integration/` | 集成套件：在真实 kube-apiserver 与 etcd 上验证跨组件性质（执行传输、内核进程、审计日志、部署进程与身份隔离）。逐用例的迁移去向与保留理由见 `TESTING.md` |


## 构建与测试

```bash
make generate    # 重新生成 deepcopy 与 CRD，并保持与 Go 类型一致
make verify      # 生成物无漂移 + gofmt + go vet
make lint        # 只做 gofmt 与 go vet
make test        # 单元测试：api/、pkg/ 与 cmd/，不需要集群
make cover       # 单元测试 + 语句覆盖率门禁（≥80%，低于阈值失败）
make integration # 集成套件：envtest 真实 kube-apiserver 与 etcd，含内建二进制的进程用例
```

单元测试住在被测包内（`package <pkg>` 或 `package <pkg>_test`），用 fake 客户端与内存替身
隔离集群、网络、设备与进程，断言结果或副作用，不依赖脚本退出码。`cmd/` 两个随镜像发布的入口
也计入单测：参数解析、必填校验与调用者令牌核实在单测里跑。集成套件在 `tests/` 下，用 envtest
启动真实 kube-apiserver 与 etcd，安装 `config/crd` 后读写对象，并运行 `tests/integration/command-process/`
两个构建后进程用例；环境变量 `KUBEBUILDER_ASSETS` 指向 envtest 二进制目录，`make integration`
会下载并设置。

### 覆盖率口径

- 指标：Go 原生 `-coverprofile` 的**语句覆盖率**。`go test` 以语句块为计数单位，不是逐物理行计数；
  本仓按该工具口径执行 ≥80% 的工单目标，差异在此注明。
- 范围：`./api/... ./pkg/... ./cmd/...` 下全部非测试生产语句，包括一次都没命中的文件与两个命令入口；
  零命中计入分母，不按包或文件豁免。
- 比较：`make cover` 直接由 `cover.out` 求和分子/分母，按精确比例与 80% 比较，取整前判定；输出形如
  `unit coverage: <covered>/<total> statements = xx.xx% (threshold 80%)`。
- 排除项（逐项）：`api/*/zz_generated.deepcopy.go` 是 controller-gen 生成的深拷贝，不作为手写
  产品源码计入；`tests/` 是集成套件与进程用例自身。命令进程用例只在集成目标执行，其命中不计入
  单测。基线与迁移后使用同一命令、同一范围。

