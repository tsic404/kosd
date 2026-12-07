# kosd

KOS 平台项目：控制面守护进程 — 对象模型、控制面 API、调和、扩展装载、身份、审计、设置项接口、目录来源、诊断适配器。

KOS 是运行在 Kubernetes 上的 homelab 操作系统。「kosd」有两种用法：说「kosd 框架层」时指契约层
（运行内核 / 框架层 / 功能包 三层承载中的中层），说「kosd 项目」时指实现该层的交付物，即本仓。
本仓是 **kosd 框架层**的实现：内核对象模型、归属标记、扩展接口与 ABI 的实现骨架。

- 设计：`tsic/kos-design` 仓的 `kosd/`（范围、契约、验收、决策记录），契约以
  <https://gitea.tsic.top/tsic/kos-design> 的 `kosd/02-contracts.md` 为准。
- 改名依据：`kosd/adr/ADR-037-framework-layer-rename.md`（框架层与承载项目同名；历史 ADR 保留旧名）。

当前阶段交付内核对象模型、归属三态、写入路径、ABI、控制面 API、通用调和内核、
扩展装载（包摘要、声明、十类贡献、依赖激活与可见性投影）、扩展停用与卸载
（数据保留语义、遗留清单与依赖阻塞）、框架版本兼容与升级预检、应用渲染与生命周期动作
（停止、启动、重启、扩缩容与资源规格）、入口形态与证书状态、升级回滚与外部改动仲裁、
备份策略调和与恢复到新实例（含演练基线）、本地账号会话、发现适配器与设备事实、卷迁移的六阶段
状态机与回滚、日志与事件读取（按应用隔离、行数与时间窗上限、不可达与凭据失效的错误语义），
以及设置域、用户偏好与目录来源三类贡献的自身语义；第一方产品面由各自的实现仓以扩展包交付，
内核只装载声明（文件管理产品的窗口、暴露卷偏好与自有数据面在 `tsic404/kos-filemanager`），
以及在已有集群上的安装、引导安装、外置控制面安装、卸载与救援：安装窗口按写入者归属判定、
注入失败可回滚、跨集群凭据只存在控制面一侧、首个 Owner 的口令经一次性领取窗口交付、
卸载输出六类遗留清单、救援只读；不含其余贡献类的语义与 Provider 能力验证。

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
| `tests/acceptance/KOSD-TC-27/` | 读投影带观测时间，超阈值标记陈旧 |
| `tests/acceptance/KOSD-TC-28/` | 同一写请求重复提交只产生一个对象 |
| `tests/acceptance/KOSD-TC-29/` | 四类失败的错误包络，断线后操作仍到终态 |
| `tests/acceptance/KOSD-TC-35/` | 计划请求无副作用，计划与执行一致 |
| `tests/acceptance/KOSD-TC-104/` | 同一对象双版本读取的字段一致性 |
| `tests/acceptance/KOSD-TC-105/` | 转换策略为无转换、集群无准入 webhook |
| `tests/acceptance/KOSD-TC-25/` | `Reconciled` 的 True、False、Unknown 三值 |
| `tests/acceptance/KOSD-TC-26/` | 重复调和无增量、超限单轮可被指标观察到 |
| `tests/acceptance/KOSD-TC-17/` | 接管、释放与放弃 |
| `tests/acceptance/KOSD-TC-11/` | 发现只读、接管显式与多来源并列 |
| `tests/acceptance/KOSD-TC-18/` | 父对象调和器不写子对象 spec |
| `tests/acceptance/KOSD-TC-19/` | 归属标记的载体 |
| `tests/acceptance/KOSD-TC-24/` | 并发写入与角色写权限 |
| `tests/acceptance/KOSD-TC-23/` | 定义安装到 Ready、十类对象可被发现 |
| `tests/acceptance/KOSD-TC-45/` | 同一配置的翻译结果一致、等价配置等价 |
| `tests/acceptance/KOSD-TC-46/` | 私有配置里的卷与入口字段被拒 |
| `tests/acceptance/KOSD-TC-47/` | 未知注解不改变阶段、健康与下游 |
| `tests/acceptance/KOSD-TC-54/` | 缺失能力与缺失命名空间停在 Pending，齐备后 Installing 再到 Ready |
| `tests/acceptance/KOSD-TC-55/` | 五次重试预算、退避上限与用户重试 |
| `tests/acceptance/KOSD-TC-56/` | 卸载阻塞可见、orphan 门槛与应用弃置清单 |
| `tests/acceptance/UPDATER-TC-50/` | 预检通过后应用新清单，回到 Ready 并记录升级完成 |
| `tests/acceptance/UPDATER-TC-51/` | 升级钩子非零退出时重新应用上一份清单并记录回滚 |
| `tests/acceptance/UPDATER-TC-52/` | 声明数据格式变更的升级被拒绝，阶段与下游不变且无绕过路径 |
| `tests/acceptance/UPDATER-TC-53/` | 外部改动强制暂停调和，错误摘要无效，三者一致后恢复 |
| `tests/acceptance/KOSD-TC-116/` | 修正、回写、仅报告三种漂移策略与无法表达的差异 |
| `tests/acceptance/KOSD-TC-123/` | 停止保留卷、入口与数据，启动恢复副本数，入口条件给出已暂停 |
| `tests/acceptance/KOSD-TC-124/` | 重启重建一次、扩缩容收敛、并发停止串行或 409、四类操作审计可分 |
| `tests/acceptance/KOSD-TC-125/` | 包默认值物化、未声明标为未限制并给出 LimitRange、覆盖只写提交字段 |
| `tests/acceptance/KOSD-TC-126/` | 上限小于请求被拒并指出字段，工作负载与投影保持原值 |
| `tests/acceptance/KOSD-TC-127/` | 停止期间写副本数被接受，启动按最后写入值收敛 |
| `tests/acceptance/KOSD-TC-72/` | 自身数据库的每日导出与离线恢复 |
| `tests/acceptance/BACKUP-TC-69/` | 应用一致性备份恢复到新实例，四项基线与源应用不变 |
| `tests/acceptance/BACKUP-TC-70/` | 同失败域目标被预检拒绝，不产生成功记录 |
| `tests/acceptance/BACKUP-TC-71/` | 被篡改的演练数据使演练与备份都失败并列出差异 |
| `tests/acceptance/KOSD-TC-117/` | 登录失败同一结果、按登录名锁定与退出 |
| `tests/acceptance/KOSD-TC-118/` | 角色变更、改口令、停用与删除前置转移 |
| `tests/acceptance/KOSD-TC-30/` | 可见性谓词：所有者、列名与未列名成员、访客 |
| `tests/acceptance/KOSD-TC-31/` | 角色写权限、所有者写定、跨所有者卷引用与策略选择器 |
| `tests/acceptance/KOSD-TC-32/` | 角色与可见性不改变入口可达性 |
| `tests/acceptance/KOSD-TC-33/` | 所有者转移：仅全局 Owner，原所有者失去管理权 |
| `tests/acceptance/KOSD-TC-34/` | 扩展页面写操作按角色与声明授权 |
| `tests/acceptance/KOSD-TC-36/` | 每类写操作一条审计记录，扩展同流，不可改删 |
| `tests/acceptance/KOSD-TC-37/` | 敏感值不出投影、日志与自身数据库 |
| `tests/acceptance/KOSD-TC-119/` | 日志按应用隔离、超限截断标位、不可见应用读不到 |
| `tests/acceptance/KOSD-TC-120/` | 集群不可达与凭据失效给出原因；事件窗口倒序、更早不可读 |
| `tests/acceptance/KOSD-TC-1/` | 安装与卸载产品不改变内核 kind 集合；对象类只在其 API 组 |
| `tests/acceptance/KOSD-TC-2/` | 能力基线不变；扩展能力只在安装期间可读 |
| `tests/acceptance/KOSD-TC-3/` | 第一方与第三方同类贡献装载、权限判定与卸载一致 |
| `tests/acceptance/KOSD-TC-4/` | 十类声明逐项可见，组件状态就绪 |
| `tests/acceptance/KOSD-TC-5/` | 未声明与未安装的贡献不可见，越界写入被拒绝 |
| `tests/acceptance/KOSD-TC-6/` | 依赖缺失时无贡献生效；一个控制器失败只影响它管理的对象 |
| `tests/acceptance/KOSD-TC-7/` | 设置项给出当前值、来源与修改入口，写入后当前值变化 |
| `tests/acceptance/KOSD-TC-8/` | 停用后设置项消失且接口被拒，重新启用后值保留 |
| `tests/acceptance/DASH-TC-14/` | 偏好按账号与扩展分域、跨浏览器一致、不进对象投影 |
| `tests/acceptance/DASH-TC-15/` | 偏好的保留语义：声明保留的仍在，默认删除的为空 |
| `tests/acceptance/KOSD-TC-106/` | 第三方产品以扩展包加入，对象类只在扩展组，页面带声明来源 |
| `tests/acceptance/KOSD-TC-107/` | 扩展对象引用内核卷时删除受阻并列出引用者 |
| `tests/acceptance/KOSD-TC-108/` | 扩展能力缺失停在 Pending，安装后继续，自报不构成验证 |
| `tests/acceptance/KOSD-TC-109/` | 扩展控制器越界写入内核对象与 PVC 被拒，声明范围仍可写 |
| `tests/acceptance/KOSD-TC-110/` | 停用撤除贡献并停控制器，对象保留，启用后恢复 |
| `tests/acceptance/KOSD-TC-111/` | 卸载按声明保留或删除数据，保留项进遗留清单；组件、引用、应用与 Provider 依赖逐个阻塞；坏声明只阻塞自身卸载 |
| `tests/acceptance/KOSD-TC-112/` | 目标框架版本不兼容时安装被拒绝并列出不兼容项 |
| `tests/acceptance/KOSD-TC-113/` | 升级预检列出框架依赖者，仍有依赖时阻塞 |
| `tests/acceptance/KOSD-TC-114/` | 文件产品与第三方同构包按声明装载、贡献逐项生效，逐项卸载后其余产品与内核集合不变 |
| `tests/acceptance/KOSD-TC-156/` | 文件产品以扩展包装载：窗口应用与偏好域随组件出现与消失，偏好按账号隔离且在卸载时按声明清掉；内核不提供文件路径，卷的授权判定不因产品改变 |
| `tests/acceptance/KOSD-TC-115/` | 第一方与第三方用同类贡献实现同一需求时行为一致；内核对象类与页面外壳不因产品改变，移除第一方后需求仍由第三方提供 |
| `tests/acceptance/KOSD-TC-142/` | 资产字节与请求摘要不符时安装与升级都被拒绝并列出两个摘要，已安装版本、入口与投影不变 |
| `tests/acceptance/KOSD-TC-170/` | 观察集内的内核对象每次变化触发一次针对该对象的调和，未声明观察的类不触发；控制器写内核对象被拒绝并点名主体与对象，自有对象写入成功 |
| `tests/acceptance/KOSD-TC-171/` | 同一控制器对同一对象无并发轮次、期间变化合并为一轮并读到最新状态；两个控制器互不阻塞，停用其一后另一个继续 |
| `tests/acceptance/KOSD-TC-172/` | 就绪与重新就绪各自对被管理对象逐一调和；停用期间的变化不补投；被引用对象删除保持阻塞，消失的对象仍触发一轮并读到不存在 |
| `tests/acceptance/KOSD-TC-173/` | 观察其他扩展的对象类使声明无效且组件不就绪并列出该类；该控制器不运行，服务该类的控制器照常调和 |
| `tests/acceptance/KOSD-TC-174/` | 进行中的轮次正常结束，停用丢弃等待与补跑轮次；重新启用只对被管理对象各调和一轮，直到新变化到达才再触发观察对象 |
| `tests/acceptance/KOSD-TC-121/` | 维护预检列出 node-local 应用与停机时长，停止先于驱逐，可迁移应用迁出，恢复后回到 Ready 且应用 spec 不变 |
| `tests/acceptance/KOSD-TC-122/` | 绕过控制面的 cordon 显示为计划外维护并列出受影响应用，人工撤销后归属消失，只驱逐不标记不产生归属，非 Owner 只读 |
| `tests/acceptance/KOSD-TC-176/` | 未摘除的节点拒绝驱逐并指出节点，字段、Pod 与审计不变；摘除后同一请求被接受并留下一条驱逐记录 |
| `tests/acceptance/KOSD-TC-177/` | 扩展控制器写不可调度字段（置位与清除）被拒绝并点名主体与对象；Member 经维护入口的发起、驱逐与恢复均被拒绝；字段与 Pod 不变、无维护或驱逐记录；Owner 经流程的摘除仍被接受并记录 |

## 对象模型

API 组为 `kos.tsic.top`。十类对象：Application、ApplicationDefinition、Volume、Endpoint、Provider、
SystemComponent、BackupPolicy、RestoreJob、NodeDevice、VolumeMigration。其中
ApplicationDefinition、Provider、SystemComponent、NodeDevice 为集群作用域，其余为命名空间作用域。

ApplicationDefinition 与 NodeDevice 没有 status 写者，因此没有 status 字段与 status 子资源；
其余八类带 `status.phase`、`status.health.state` 与 `Reconciled` 条件。

`spec` 字段由契约逐个加入：尚未固定字段的对象保持空 spec，实现不发明线格式。当前已兑现
C-60 的 `spec.owner`（五类带所有者的对象）、C-59 的 `Application.spec.visibility`、
C-41 的 `BackupPolicy.spec.selector`/`schedule`/`consistency`/`target`/`retention`/`drill`、
`status.lastBackup`（基线四项）、`status.lastDrill` 与 `status.running`（在办的长动作），C-42 的
`RestoreJob.spec.policy`/`targetApplication`/`inPlace` 与 `status.phase` 四阶段、`status.backupPath`
（解析出的运行目录）及差异项，C-17 的 `SystemComponent.spec.package`（工件引用与 sha256 摘要）与
C-28 的 `spec.disable`（停用请求）、
C-32 的 `Application.spec.definitionRef`/`namespace`/`config`/`volumes` 与定义侧
`spec.package`/`config`/`template`/`hooks`/`chart`/`requires`、C-66 的
`Application.spec.replicas`/`paused`、C-67 的 `Application.spec.resources`、
`status.resources` 与定义侧 `spec.resources`（包默认值），C-33 的
`status.retryCount`、`status.nextRetryAt`、`status.uninstall`，C-46 的
`Endpoint.status.certificate`（签发者、就绪、到期与告警窗口）与 `CertificateReady` 条件，
以及 C-70 的 `NodeDevice.spec.node`/`collector`/`observedAt`/`devices`。

## ABI

- 同一时刻服务 `v1alpha1` 与 `v1beta1`，存储版本为 `v1beta1`；两版逐字段同结构，转换策略为
  `None`，不存在转换 webhook。
- `api/v1beta1` 是 `api/v1alpha1` 的结构副本，双份类型是刻意的：C-16 要求相邻版本同结构，
  复制让差异在代码里可见，`pkg/abi` 与 `config/crd` 的自检让它无法悄悄漂移。
- 扩展对象类属于扩展自己的 API 组，不得出现在 `kos.tsic.top`（C-19）。

## 标记

`pkg/markers` 固定 C-02 的九个键：归属（`managed-by`、`owner-uid`、`adopted-by`、
`adoption-reason`）、放弃（`declined`）、释放（`released`）、有效性（`invalid`、`stale`）。
除 `adopted-at` 用注解外一律用标签；未列入的注解不改变行为。

## 写入路径

`pkg/write` 把 C-03/C-04 的写入者分配写成表：主体、对象类与对象部位（`spec`、`status`、
标记）三者查一张表，表外即拒绝，拒绝信息带上主体与对象。用户写入走服务端合并提交，字段
管理器按主体区分，同一字段集的第二个写者拿到 409 与当前对象；不相交字段集都保留。

`pkg/adoption` 是 C-02 的三个动作。接管写入归属标记，并在 `kos-system` 留下一条
`immutable` 的 ConfigMap 记录，内容等于接管前 spec；释放移除归属标记，对象保持当前状态且
KOS 不再写它；放弃写入 `declined`，对象留在 unmanaged，不再被列为可接管对象。

`pkg/serial` 是显式门：调和循环之外的读—改—写动作（接管、释放、放弃）按对象键串行；
调和轮次自身由 `pkg/reconcile` 的去重队列保证同一对象同时最多一轮，两层不共用锁，
跨层并发写由服务端冲突判定收口：服务端合并提交按字段集、显式更新按 `resourceVersion`，
都返回 409 与当前对象（C-05）。

## 控制面 API

浏览器与扩展只有这一个读写入口（C-12），控制面自己持有集群客户端，不把凭据交给调用方。

| 方法 | 路径 | 语义 |
|---|---|---|
| `GET` | `/api/v1/resources/{kind}` | 一页投影；`limit`、`continue`、`labelSelector`、`namespace` |
| `GET` | `/api/v1/resources/{kind}/{name}` | 单对象投影 |
| `POST` | `/api/v1/resources/{kind}` | 创建；202 已接受 + 对象引用 |
| `PUT` | `/api/v1/resources/{kind}/{name}` | 更新客户端所有的字段；需 `If-Match` 或 `metadata.resourceVersion` |
| `DELETE` | `/api/v1/resources/{kind}/{name}` | 删除；需 `If-Match` |
| `GET` | `/api/v1/apps` | 已安装组件的窗口应用投影：扩展、组件、阶段、摘要与 `App` 清单；已登录角色可读，无写路径（C-59、C-73） |
| `POST` | `/api/v1/plan-requests` | 三类差异、摘要与警告；不写任何对象 |
| `POST` | `/api/v1/apply-requests` | 接受期望对象集后执行；进度从对象本身读取 |
| `POST` | `/api/v1/action-requests` | 应用动作 `retry`/`orphan`/`confirm`/`restart`/`reinstall`/`stop`/`start`/`scale`；系统组件动作 `release`（KOSD-C-102）；202 已接受 + 动作记录引用 |
| `GET` | `/api/v1/pods/{namespace}/{name}` | 某应用的 Pod 运行态投影：只读，只含该应用工作负载的 Pod，每项带来源类型、观测时间与陈旧标记；停止的应用为空 |
| `DELETE` | `/api/v1/pods/{namespace}/{name}/{pod}` | 删除该应用的一个 Pod：按应用的角色写权限判定，重复提交按成功处理并各留一条审计；应用 spec、副本数、卷与入口不变 |
| `POST` | `/api/v1/node-maintenance/preflight` | C-65 预检：受影响 node-local 应用与卷、预计停机时长、不可判定项；不写任何对象 |
| `POST` | `/api/v1/node-maintenance` | 摘除：预检不可判定时拒绝，否则写节点不可调度字段并记 `maintain`；202 已接受 + 节点引用 |
| `POST` | `/api/v1/node-maintenance/drain` | 停止之后驱逐：node-local 应用仍在运行时返回 409，驱逐只经运行内核的驱逐接口 |
| `DELETE` | `/api/v1/node-maintenance/{name}` | 恢复：撤销不可调度并记 `restore`；202 已接受 |

- 系统组件的 `release` 一次性释放删除中且声明不可读的组件；组件未删除、声明可读或仍有依赖者时按三种可区分的原因拒绝，依赖者随错误列出。释放记录不写组件 spec，重复提交收敛到同一记录。
- 读投影每项带 `observedAt` 与 `stale`；陈旧阈值是 `controlplane.StaleThreshold`（2 分钟），所有来源共用。确知发现来源时，投影的 `sources` 列出全部上报的适配器标识。
- `GET /api/v1/logs/{namespace}/{name}` 的 `pod` 查询参数把读取收窄到该 Pod 的容器：同应用其他 Pod 的行不出现，窗口、行数上限与可见性判定不变。单 Pod 删除在审计流中记 `delete-pod`，与 `stop`/`start`/`restart`/`scale` 可区分。
- 写请求返回 202 与对象引用，不返回已完成；工作在接受后继续，客户端断线不影响推进。
- 同一写请求重复提交收敛到同一对象；已存在且期望状态不同时报 `object_exists`。
- 写请求带 `If-Match`（或 `metadata.resourceVersion`）；版本已变时由 API server 判冲突，返回 409
  与当前对象 `current`，不静默覆盖。
- 分页游标绑定对象类型、命名空间与过滤条件；不属于本次查询的游标被拒绝，不会静默漏数据。
- 失败响应统一为 `{"error": {...}}`，含 `code`、`message`、`stage`、`object`、`retryable`、
  `requiresUserAction`、`sideEffects`。`code` 在一个主版本内不变。
- 内核十类之外，已激活组件声明的扩展对象类也由控制面服务；扩展对象类用 `apiVersion`
  （读、删）或请求体的 `apiVersion`（写）指名 API 组。未声明或未安装的类返回
  `capability_missing`（C-19、F16），对象类只在组件激活时被服务。
- `GET`、`GET {name}`、`DELETE` 的扩展对象类通过 `apiVersion` 查询参数指名其 API 组与版本。
- 应用写入在落库前校验配置：`spec.config` 的键必须由定义的配置结构声明，卷尺寸、存储策略、
  主机名与端口由 Volume/Endpoint 对象持有，写进私有配置返回 `invalid_field` 并指出冲突字段（C-32、F3）。
- 动作请求写成 `kos-system` 的一次性动作记录；应用调和器读取后删除。`retry` 只接受 Failed
  或升级已回滚的应用，`orphan` 只接受阻塞超过十分钟且阻塞清单非空的 Uninstalling 应用，
  `restart` 只接受已安装（Ready/Upgrading）的应用，`confirm` 只接受外部改动待确认的应用，
  并须给出目标摘要。
- `stop` 写暂停标记且不改 `spec.replicas`；`start` 清除暂停标记；`scale` 写 `spec.replicas`
  （需 `replicas`，非负）。三者以存储对象的 `resourceVersion` 提交，并发写入按 C-05 返回 409
  与当前对象。`restart` 走一次性记录，只重建工作负载，不改用户 spec、卷与入口。
- 四类操作在审计流中各自留有 `stop`、`start`、`restart`、`scale` 记录；审计通过
  `controlplane.Auditor` 注入（C-14）。
- 应用资源规格在写入前校验：数量必须可解析且非负，上限小于请求返回 `invalid_field` 并指出
  `spec.resources.limits.*`；包默认值在创建时物化进 `spec.resources`，更新只覆盖提交的字段。
- 节点维护四步由 Owner 发起与恢复，其余角色只读；维护状态落在运行内核节点对象的不可调度字段，
  不新增对象也不新增元数据契约，进度从该字段与节点设置读取（C-65）。请求体按模型严格解码，
  模型之外的字段一律拒绝，因此不存在强制驱逐入口；驱逐失败如实返回并列出已驱逐对象，不降级为直删。
  node-local 应用由自身调和在观察到不可调度后停止并记录原因，恢复后回到加载路径（C-40、C-66）。

## 扩展装载

`pkg/extension` 把 C-17 至 C-20 与 C-28 写成一条装载流水线：

- **安装请求**：`SystemComponent.spec.package` 给出工件引用与 sha256 摘要；工件是带
  `manifest.json`、`assets/` 与 `digest` 的包，摘要覆盖清单与全部 UI 资产，结构与摘要任一
  不匹配即拒绝。`Installer` 读取集群里带归属标记的组件，经 `ArtifactSource` 取回工件。
  同一扩展标识同时只保留最先安装的版本；adopted 组件不携带包，也不贡献对象类、页面或控制器。
- **工件来源**：部署形态的控制面用 `extension.DirectoryArtifacts` 从 `-packages` 指定的目录
  （默认 `/var/lib/kosd/packages`）读取，组件的 `spec.package.reference` 是该目录下的相对路径；
  每个装载轮次重读文件，摘要按读到的真实字节重算，不符即拒绝并给出实际与声明的摘要，路径
  逃逸目录的引用被拒绝。运维把包文件放进控制面所在节点的该目录即完成投递（`config/deploy`
  以只读卷挂入容器，`pkg/install` 渲染同一份工作负载）；第一方系统应用与第三方扩展走同一
  目录与同一 `SystemComponent` 通道，没有专用 API。
- **声明**（C-18）：标识、版本、目标框架版本、十类贡献（对象类、控制器、能力、页面与动作、
  设置项、目录来源、发现适配器、诊断适配器、偏好结构、窗口应用）以及依赖（能力与组件，均带
  版本范围）。目标框架版本随声明装载，兼容判定属于独立契约。
- **激活**（C-28）：按依赖求不动点，只有能力基线与已激活组件能满足的依赖才算满足。依赖不满足
  时组件不可用、状态列出缺失项，且没有任何贡献生效；某一贡献类校验失败只让该类缺席，组件
  降级，其余类照常生效。
- **可见性投影**：`Registry` 只回答已激活声明里的贡献，未声明的一律不出现；能力清单是 C-09
  的八项基线加扩展能力（扩展能力名带扩展标识前缀）；页面按会话角色给出可见性判定；对象类
  解析供控制面判断某个扩展类是否正在被服务。
- **窗口应用投影**：`Registry.Apps()` 与 `Registry.AppsOf(identifier)` 给出已激活组件的
  `App` 清单，并带上声明扩展、组件名、阶段与已验证的包摘要；卸载或停用后清单消失，
  `GET /api/v1/apps` 把同一投影交给桌面（C-73）。
- **控制器**（C-20）：`ControllerSet` 为每个声明的控制器启动一条 `pkg/reconcile` 循环，
  连续失败达到阈值即判为不可用；只有该控制器管理的对象投影为 Unknown，其他扩展与内核对象
  保持自己的状态。声明里的写入范围经 `WriteScope.Admit` 转成写入路径检查的分配。
- **组件状态**：`Installer` 以组件调和者的身份写 `status`，含 `phase`、`health` 与
  `PackageVerified`、`DependenciesMet`、`ContributionsLoaded` 三个条件；状态未变化时不写。

- **删除受阻**（C-17、C-46、C-48）：组件调和者在首次 install 轮给每个受管组件加 finalizer；
  删除仍被入口依赖边引用的组件时对象停在 Terminating，`DeprovisionBlocked` 为真并逐个列出
  依赖者，依赖消失后才释放。前提是门已附加：首次观察之前就删除的组件不被持有（apiserver
  拒绝给删除中的对象新增 finalizer），按卸载退出装载集。依赖边有两条建立路径：入口 spec 的
  `tls.issuerRef`/`auth.providerRef`，以及省略签发者时状态记录的解析结果；入口侧把证书状态
  写成 `status.certificate` 与 `CertificateReady` 条件，投影对到期窗口内的证书给出告警。
- **偏好与退场**：声明了偏好结构的组件在每次装载后把「保留或删除」连同所属组件对象写进
  数据库的域记录；只有组件对象消失（卸载）、按删除门退出装载集，或改为声明另一扩展时，
  未声明保留的域才连同数据删除，声明保留的域留下。包不可读、摘要不匹配、声明非法或依赖
  暂缺的组件对象仍在本轮装载集里，其域保持不动（C-27、C-29）。设置项的值随停用保留，
  不随贡献撤除删除。

停用、卸载、框架版本兼容、其余扩展数据的保留与其余贡献类的语义不在本阶段实现，分别属于
独立契约；组件删除只做依赖检查阻塞，被阻塞期间的数据与工作负载处理不在本阶段。

## 设置、偏好与目录

- **设置域**（C-23）：`pkg/settings` 把已激活组件声明的设置项投影成当前值、来源（声明的写者）、
  修改入口与不可修改原因。写者不是用户或未声明可修改的项没有入口，写入返回 `invalid_field`
  并说明原因；用户写入的项按作用域（集群、节点、用户）取值，节点级项必须带 `node` 且节点名
  须是 DNS 子域，用户级项只读写调用者自己的值。设置项随组件出现与消失，值在停用期间保留。
- **偏好**（C-27）：偏好按扩展标识与账号分域存进控制面数据库，同一账号换浏览器读到同一份；
  未声明的键写入被拒，存储中超出结构的键在读取时被忽略；偏好不是对象，不出现在对象投影里。
- **目录**（C-24）：目录来源声明条目；同步以 `catalogue-sync` 身份写 `ApplicationDefinition`，
  只有定义合法（内容与包摘要一致、依赖满足）的条目才写入。条目带显示信息、版本、依赖、
  安装参数结构与摘要；摘要不匹配或缺依赖的条目仍可见但不可安装并给出原因，缺依赖的条目把
  缺失能力逐个列在 `missing`。条目标识跨来源唯一：两个来源声明同一条目标识时，先装载的
  一方保留该标识，后者记为贡献冲突并降级，同步因此不会在轮次间改写同一份集群作用域定义。
  来源移除后条目消失，已安装应用与定义保留，升级路径在目录读取中标为来源缺失。
- **应用中心**（C-31、C-32）：应用中心是 `kos-appstore` 扩展包声明的产品面——一个目录来源
  （发行版应用定义随该制品分发）与一个应用中心页。kosd 不内置该页面、来源、页面读取或条目
  数据：组件未安装时页面不存在，卸载后随组件消失；页面显示目录条目与升级路径，并给出安装
  （`POST /api/v1/resources/Application`）与升级（`PUT /api/v1/resources/Application`）入口。
  安装参数不出现在页面声明里：每个条目带配置结构，`pkg/pages` 读取时按结构生成安装表单的字段
  （类型对应的控件、默认值、必填、范围、枚举与敏感标记），字段不硬编码；不可安装的条目
  连同原因与缺失能力一起给出，界面在提交前看到的就是写入路径的同一套判定。敏感参数在
  表单里只带标记、不带值，界面据此渲染只写控件，是否已设置从投影的掩码读出。创建
  `Application` 时，若定义正被某个目录来源提供，控制面先按条目判断：缺依赖的条目拒绝写入并
  列出缺失能力（`capability_missing`），包内容与摘要不符或依赖声明无法判定的条目按被拒绝的值
  返回（`invalid_field`）；应用对象不产生。判定只作用于创建：既有应用走 C-33 留在 Pending 并
  给出原因，能力被撤后仍可改写，不会被条目状态冻结。来自来源之外的直接安装仍按 C-33 停在
  Pending。
  安装与升级都在落库前按配置结构校验（类型、必填、范围、枚举），越界写入返回 `invalid_field`
  并指出字段与约束。敏感参数只随渲染进入应用声明的命名空间：投影、计划差异、日志与诊断包
  都不回读该值，投影只显示它已设置。

| 方法 | 路径 | 语义 |
|---|---|---|
| `GET` | `/api/v1/settings` | 设置项投影；`node` 指名节点级项的目标节点 |
| `PUT` | `/api/v1/settings/{id}` | 写一项设置值；只接受用户写者且可修改的项 |
| `GET` | `/api/v1/preferences/{extension}` | 当前账号在该扩展域内的偏好 |
| `PUT` | `/api/v1/preferences/{extension}/{key}` | 写一个已声明的偏好键 |
| `GET` | `/api/v1/catalogue/entries` | 目录条目与是否可安装 |
| `GET` | `/api/v1/catalogue/upgrades` | 已安装应用的升级路径（`Available`/`SourceMissing`） |

## 调和与状态轴

`pkg/reconcile` 提供通用循环：请求只携带对象名，每轮读取当前事实；队列对同一对象去重，
同一对象的调和因此串行。每轮有固定时间预算（C-06 的上限），以轮次上下文的 deadline
下发；调和器必须在预算内返回，忽略 ctx 的调和器会阻塞该 worker，直到它返回。超过预算的
轮次计入 `kos_reconcile_round_over_limit_total`，每轮耗时记录在
`kos_reconcile_round_duration_seconds`，panic 的轮次计入
`kos_reconcile_round_panics_total` 并作为失败重试。长时间动作应由调和器创建 Job 后返回，
由下一次观察推进，不在轮内同步等待。返回错误按退避重试；`RequeueAfter` 安排下一次观察。

`pkg/state` 提供两条正交状态轴。`Reconciled` 条件取值 True（期望状态已完整应用）、
False（仍有待处理动作或被阻塞，`reason` 给出原因）与 Unknown（无法观察）；没有条件即
Unknown，表示尚无写者观察过该对象。失败由对象自己的失败条件表达，不并入
`Reconciled`。`EvaluateHealth` 按 Unknown、Unavailable、Degraded、Healthy 的优先级
求值：无法观察不推断为 Healthy，期望副本大于零且就绪为零、必需依赖不可用或必需卷丢失
判 Unavailable，部分就绪、非必需依赖降级、下游漂移或能力保证不足判 Degraded；暂停与
维护停止按有效期望副本零判定。

## 应用渲染与生命周期

`pkg/app` 把 C-32 的包结构与 C-33 的生命周期落成可执行的规则。定义的配置结构是界面字段的
唯一来源：类型、默认值、必填、范围、枚举与敏感标记都在这里声明，提交的值在写入前被解析、
补默认值并按类型归一，因此显式写出默认值与省略它渲染出同样的结果。翻译模板是纯函数：
只读应用名、声明命名空间、解析后的配置与卷声明名，不访问外部服务、不使用随机数，同一输入
产生同一输出。渲染产物必须落在应用声明的命名空间；包声明存储类、自带卷模板或渲染
PersistentVolumeClaim 都被判为非法包。

应用调和器按 C-33 推进阶段。缺定义、缺必需能力或缺声明命名空间时停在 `Pending` 并写出对应
原因与失败条件；前置齐备后先写 `Installing`，下一轮渲染并写入声明命名空间内的全部下游对象，
随后进入 `Ready`。可重试失败在五次预算内保持 `Installing`，`retryCount` 递增、`nextRetryAt`
给出下一次尝试时刻，退避从 10 秒起指数增长、上限 5 分钟；第五次失败进入 `Failed`，不再自动
重试。用户经控制面提交 `retry` 动作重置预算并回到 `Installing`。

停止、启动、重启与扩缩容按 C-66 收敛。`stop` 只写 `spec.paused`，调和器把可伸缩工作负载
（Deployment、StatefulSet、ReplicaSet）的副本数收敛到零，卷、PVC、Service 与入口路由保持
不动；暂停期间 health 按有效期望副本零判定（观察到则 Healthy，无法观察则 Unknown），phase
保持进入暂停前的 Ready/Upgrading。`start` 清除暂停标记，副本数回到 `spec.replicas`，未被
写入时回到包渲染的值。`scale` 写 `spec.replicas`，写入值在暂停期间同样被接受，启动后按最后
写入值收敛。`restart` 经一次性动作记录提交，调和器删除渲染过的工作负载并在同一轮按基线重建
一次，不写用户 spec，不删除卷与入口。删除是 KOS 自己的写入，因此它的「缺失」不按外部改动处理：
`reconcile`、`adopt`、`ignore` 三种策略下重启都会重建，且不写 `status.drift`。可伸缩工作负载
之外的对象不参与副本收敛。

基线保存包渲染的清单，同时记下那一轮实际写下的暂停、副本与资源事实。漂移比较前先把基线
按这些事实收敛回来，所以停止与扩缩容不会被读成外部写入：`adopt` 与 `ignore` 策略下两者同样
收敛，漂移记录只针对真正由外部改动的字段。

C-67 的资源规格是 spec 的一部分：`ApplicationDefinition.spec.resources` 声明包默认值，创建
应用时物化进 `spec.resources`，之后定义更新不再影响已存在对象。调和器把 `spec.resources`
写到每个容器与 init 容器的 requests/limits；覆盖只写提交的字段，未覆盖字段保持默认值。未声明
资源的应用不加任何值，`status.resources.unlimited` 为 true，`status.resources.limitRange`
给出仍然生效的命名空间 LimitRange 名称。上限小于请求在写入前被拒绝并指出字段。经原生接口
创建、默认值只落在 `status.resourceDefaults` 的应用同样按冻结默认值判定：API 只提交上限时，
请求取自该快照，上限低于快照请求的写入被拒绝，而写入本身仍只带提交的字段。快照落地之前
（应用仍 Pending、尚未完成首轮调和）判定改用定义当前的默认值，因此这个窗口里上限低于包请求
的写入同样被拒。

应用调和器在应用对象上放自己的 finalizer 作为卸载门：删除请求到达后进入 `Uninstalling`，
逐个删除渲染过的下游对象并保留卷与 PVC；仍有对象存在时把阻塞清单、起始时刻与是否超过
10 分钟的 `stalled` 写进状态，投影因此能显示卡住与阻塞对象。`orphan` 动作放弃这些下游对象、
释放卸载门，结果由应用调和器写入 `kos-system` 的一份不可变应用弃置清单，而不是写进即将
消失的应用状态；清单在应用对象消失后仍可读。

健康从**已存储**的对象求值：渲染出的期望文档没有 status，读它会把每个工作负载
应用判成 Unavailable。内核没有 watch 源，阻塞与已就绪的应用都按有界间隔重新观察。

C-11 的能力需求比较按固定规则执行：先取满足版本范围的最高版本，再逐项比较保证；必需能力
完全缺失停在 `Pending`，能力存在但保证不足时照常安装并把 `能力.保证键` 列进失败条件与
Degraded 健康。能力来源是 `pkg/app.CapabilitySource`；Provider 注册（C-47）尚未接入时默认为空。

## 升级、回滚与外部改动仲裁

`pkg/app` 的升级路径按 C-34 的三步执行。应用当前 spec 的摘要与已应用基线不一致时才算升级
请求：把定义指向新包或改配置都算，目录更新定义本身不算，因此定义更新不改变已安装对象
（C-32）。预检先跑：配置差异按字段列出，渲染差异按对象给出创建、更新（含字段路径）与删除，
不可逆项与迁移要求单独成列。基线保存 spec 摘要、包摘要、数据格式、渲染摘要与上一份清单，
所以回滚与应用外写入的判定都不依赖定义对象还在不在。两个同名字段语义不同、不可互相比较：
`status.applied.renderDigest` 是基线保留的**包渲染清单**摘要（不含暂停、副本与资源事实，
这些事实记在旁边），`status.upgrade.renderDigest` 是同一份清单按这些事实收敛之后的**目标**
摘要，也是应用该目标后集群持有的集合与用户确认时提交的摘要。

不可逆项一律拒绝且没有确认绕过：数据格式变更（包声明的 `spec.package.dataFormat` 与基线
不同，删掉声明也算变更）、删除卷声明、缩容卷。规则拒绝时阶段不变，`IrreversibleUpgrade`
条件给出原因，预检结果留在 `status.upgrade`。存储类变化不拒绝，而是在卷的期望策略与实际
策略不一致时给出 `VolumeMigration` 迁移要求。卷的尺寸与策略事实读自真正持有它们的对象：
卷以同名创建的 PVC（声明命名空间内）给出请求尺寸与策略，绑定到的 PV 给出实际策略；绑定了
却读不出尺寸的卷按不可判定处理，预检直接拒绝而不是放行（`VolumeSource` 是读取它们的接缝）。

预检通过后先写 `Upgrading`，下一轮写入新清单并运行包声明的 `upgrade` 钩子；钩子非零退出即
失败，调和器把基线里的上一份清单重新应用，删掉失败升级新建或改名留下的对象，回到 `Ready`
并写入 `UpgradeRolledBack` 事件，集群里只剩上一版本的清单。回滚只保证对象形状，数据由升级前
的备份点负责。同一个目标被回滚后不再自动重试：写新目标
或提交 `retry` 动作才会再次尝试，避免故障包让工作负载来回滚动。

外部写入按 `spec.driftPolicy` 处理：`reconcile`（缺省）以期望值获胜并改写回，`adopt` 把下游值
记进 `Application.status.drift` 且不改用户 spec，`ignore` 只报告差异；后两者保留外部值、写
`Drifted` 失败条件并让健康为 Degraded。只有 `adopt` 记录，并且只有配置结构能表达的差异才记录：
调和器用每个配置字段的探针渲染判断哪些渲染路径由配置驱动，表达不了的差异拒绝记录、漂移
条件保留。声明不可逆升级的应用被外部写入时强制暂停：`Reconciled=False`、原因为外部改动待
确认，期间不写回也不继续升级。用户经控制面提交 `confirm` 动作与目标摘要，API 进程在
`kos-system` 写一条一次性动作记录并带上提交时的 spec 摘要；应用调和器读取后删除。第三项
一致是对下游的观测而不是再渲染一次 spec：调和器按目标清单逐对象读取集群，只有记录目标摘要
既等于该观测、又等于当前 spec 请求的渲染摘要，且记录里的 spec 摘要等于当前 spec 摘要时，才把
它作为新基线恢复调和。目标摘要按当前 spec 的暂停、副本与资源事实收敛后计算，观测侧的清单
走同一份收敛，所以已停止或已扩缩容的应用也能确认。因此没有在外部真正升级过的确认不会被接受，
旧记录消费后也不再生效。

## 账号、会话与自身数据库

`pkg/identity` 实现 C-63 的本地账号与会话，以及 C-61 的控制面自身数据库。浏览器身份只有本地账号；
Kubernetes 凭据不进入浏览器。

- 登录：账号不存在、口令错误与账号停用返回同一错误（`login_failed`）；计数键是登录名，连续五次失败后
  该名字锁定五分钟，`retryAfterSeconds` 给出剩余时间；成功登录与锁到期都清零。计数行在十五分钟无进展后
  由下一次失败清理，未认证的登录路径不会让这张表无限增长。
- 会话：空闲十二小时与绝对七天取先到者，响应可读剩余秒数。退出、改口令、停用与删除立即结束相应会话；
  改口令保留当前会话、作废其余会话。角色不写入会话，每次请求按账号当前角色求值。
- 账号：由 Owner 创建、停用、启用、改角色与删除；账号以一次性口令创建，首次登录必须先改口令
  （`password_change_required`），此前只放行改口令、退出与会话读取。最后一个可用 Owner 不能被停用、
  降级或删除；删除前必须转移其拥有的应用、卷、备份策略、恢复作业与卷迁移，未转移时返回
  `account_has_objects` 与 `ownedObjects`。
- 首个 Owner 的口令按安装形态交付：已有集群与引导安装由安装输出给出；外置控制面形态只经领取窗口
  交付一次——安装完成时开窗、固定三十分钟后关闭，只接受控制面主机回环地址的请求，首次领取时生成并
  返回口令，随即关窗，同一安装的第二次领取被拒绝。窗口的开窗时刻与截止时点记在自身数据库里，
  控制面重启不推迟截止时点；保留数据库的重装不重新开窗，也不新建首个 Owner。
- 口令只保存 argon2id 单向摘要，会话只保存令牌摘要；日志、响应与投影响应都不含口令。
- 审计是追加流：每个写操作（含被拒绝的尝试）写一条记录，字段为操作者、对象、动词、结果、时间、来源
  与扩展标识；对象写与账号写（建号、改角色或停用、删除、改口令）同流。集合 apply 按对象取各自的
  判定结果记账，内核对象与扩展对象不会互相带上对方的扩展标识。表由迁移脚本加触发器拒绝改写与删除，
  API 不暴露任何审计写入口。
- 数据库是单文件 SQLite（纯 Go 驱动），存放用户、会话、按扩展分域的偏好、设置值与审计，
  不在调和路径上。schema 由内嵌迁移脚本按版本前滚，`Rollback` 反向执行最新一版。
  数据库不可用时登录、设置与偏好的读写失败（`database_unavailable`），已登录会话的读请求
  从内存副本照常提供，集群与调和不受影响。
- 每日导出用 `VACUUM INTO` 把一致性快照写到配置的备份目标；未配置目标时跳过并在 `Exporter.Status`
  留下可观察提示。恢复是离线动作：控制面停机后用 `Restore` 以导出文件替换数据库文件，再启动；
  账号、偏好与审计回到导出时刻。

| 方法 | 路径 | 语义 |
|---|---|---|
| `POST` | `/api/v1/auth/login` | 登录；返回令牌与剩余有效期 |
| `POST` | `/api/v1/auth/logout` | 退出，结束当前会话 |
| `GET` | `/api/v1/auth/session` | 当前身份与剩余有效期 |
| `PUT` | `/api/v1/auth/password` | 改自己的口令；其余会话作废 |
| `GET` | `/api/v1/accounts` | 账号列表（Owner） |
| `POST` | `/api/v1/accounts` | 创建账号并返回一次性口令（Owner） |
| `PUT` | `/api/v1/accounts/{name}` | 改角色或停用/启用（Owner） |
| `DELETE` | `/api/v1/accounts/{name}` | 删除账号；仍有归属时拒绝（Owner） |
| `POST` | `/api/v1/bootstrap/owner` | 外置控制面形态下领取首个 Owner 的一次性口令（免会话，仅控制面主机） |

除登录与首个 Owner 的领取外，所有路由都要求 `Authorization: Bearer <token>`。`identity.Authorizer` 把 `pkg/access`
的 C-59/C-60 规则接到控制面 API：Guest 只读；Member 只写自己拥有的应用、入口、卷、备份策略、
恢复作业与卷迁移；Owner 写全部。可见性谓词（`Application.spec.visibility`）只过滤面板读取，
不改变入口可达性；`spec.owner` 由 API 以会话身份写入且不可变，只有全局 Owner 能转移；跨所有者
卷引用与备份策略选择器在写入时被拒绝。扩展对象的写角色取声明的 `objectWriters`，未声明时只由
Owner 写。每类写操作同时向 `identity.Audits` 追加一条审计记录（C-14）。

## 安装形态

C-54 的三种形态共用一条流程（`pkg/install`）：预检、命名空间、对象定义、权限、控制面工作负载、
就绪、首个 Owner；安装窗口在前后两个快照之间按写入者归属判定（C-15）。

| 形态 | 入口 | 控制面工作负载 |
|---|---|---|
| `existing-cluster` | `Installer.Install` | 被安装的集群内 |
| `bootstrap` | `Installer.Bootstrap` | 引导出来的集群内，节点数由声明给出 |
| `external-control-plane` | `Installer.InstallExternal` | 另一个集群内 |

外置形态把一次安装分成两侧：

- 被管集群（`Config.Dynamic`/`Kube`/`APIExtensions`）：内核十类对象定义、控制面身份
  `kos-control-plane` 的 ServiceAccount 与集群作用域权限，以及声明命名空间的命名空间级权限。
  没有控制面 Deployment 与 Service。
- 控制面集群（`Config.ControlPlaneCluster`）：自己的命名空间、控制面工作负载与 Service，以及
  `kos-managed-cluster` Secret——被管集群的地址、CA、控制面身份的令牌与令牌的到期时刻
  （`credential` 步骤铸造，只写入控制面一侧，C-14）；工作负载以 `KUBECONFIG` 读取它。
  到期时刻取集群返回的 `expirationTimestamp` 而不是请求的有效期，因为集群会自行裁剪。
- 运行侧用 `install.ManagedClients` 从该 Secret 建出被管集群的客户端，控制面 API 的投影与调和都经它
  读写被管集群；令牌的身份是被管集群里的 `kos-control-plane`，不是执行安装的调用方。
  凭据带可读的生命周期：到期前三十天内 `Credential.Notice` 给出续期提示，过期后 `ManagedClients`
  在读任何对象之前就以 `ExpiryError` 拒绝；`install.RenewManagedCredential` 用两侧集群重铸令牌并替换
  Secret，地址与 CA 保持不变，且只接受与 Secret 中地址同源的被管集群（不一致时返回配对错误）。
- 安装窗口判定被管集群；控制面集群只接收本次安装自己的命名空间与上述对象。
- 卸载按形态分两侧：控制面集群删除工作负载、Service 与该 Secret，被管集群删除控制面身份的
  ServiceAccount、权限与对象定义（`UninstallConfig.ControlPlaneCluster`）。
- 首个 Owner 在 `first-owner` 步骤创建但不给出口令；开窗发生在安装窗口判定通过之后，即安装完成时。
  口令只经 `POST /api/v1/bootstrap/owner` 领取一次（C-68），安装输出只给出该地址与操作说明。

## 构建与测试

```bash
make generate   # 重新生成 deepcopy 与 CRD，并保持与 Go 类型一致
make verify     # 生成物无漂移 + gofmt + go vet
make lint       # 只做 gofmt 与 go vet
make test       # 单元测试 + 验收测试（自动下载 envtest 二进制）
make acceptance # 只跑 tests/acceptance，输出用例名
```

验收测试使用 envtest 启动真实 kube-apiserver 与 etcd，安装 `config/crd` 后读写对象；
环境变量 `KUBEBUILDER_ASSETS` 指向 envtest 二进制目录，`make test` 会下载并设置。

## 控制面制品

控制面是一个可执行进程与一个镜像，进程入口在 `cmd/kos-control-plane`：它把对象 API、账号与
会话、设置域、目录来源、页面外壳、窗口应用投影与扩展装载装配成一个进程，并周期性重跑扩展
装载以刷新贡献投影。页面外壳的装配入口是 `pkg/panel`：进程与验收 harness 都调用它，
所以两者注册的读取器是同一张表；kos-diagnostics 的读取器在这里按产品标识注册，页面本身
仍只随激活声明出现与消失。

```bash
# 镜像：tag 就是 pkg/install 渲染的 DefaultImage，安装拉到的正是这里构建的产物。
docker build -t ghcr.io/tsic404/kos-control-plane:v0.1.0 .

# 集群：对象定义在前，工作负载与它需要的权限在后。
kubectl apply -f config/crd/ -f config/deploy/

# 扩展包：放到控制面所在节点的 /var/lib/kosd/packages（k3d 可用 docker cp 投递到节点容器），
# 再创建 spec.package.reference 指向该文件的 SystemComponent；控制面每个装载轮次重读该目录。

# 探针：健康端点不需要会话，回答 ok / degraded / unavailable 与原因。
kubectl -n kos-system port-forward deploy/kos-control-plane 8080:8080 &
curl -s localhost:8080/api/v1/system/health
```

`config/deploy/kos-control-plane.yaml` 由 `pkg/install` 的渲染结果生成，两者由
`pkg/install/deploy_test.go` 钉在一起：同一镜像、单副本与 `Recreate` 策略。节点没有出网时，
镜像经 `docker save | ctr import` 旁路导入，`imagePullPolicy` 取默认的 `IfNotPresent`
即可命中。

同一个镜像还带 `kos-backup`：策略的 CronJob 以 `kos-backup trigger --namespace … --policy …`
启动，安装的 `--backup-image` 因此可以指向本镜像的同一摘要。该入口只确认计划时刻，不读写卷
数据；复制与摘要由控制面进程的工作进程执行（C-42、C-57）。

控制面数据库放在命名空间的声明 `kos-control-plane-data` 上，由集群默认 StorageClass 供给，
挂进 `/var/lib/kosd/data`，所以重建 Pod 后账号、会话、偏好与审计保留；集群因此需要一个默认
StorageClass。节点本地后端会把 Pod 固定到数据所在节点：该节点不可调度时替代 Pod 保持
Pending，不会在另一节点以空库就绪。声明按命名空间隔离，同一节点上的不同安装不共用数据库。
扩展包目录是另一块只读卷，仍从控制面所在节点投递。
