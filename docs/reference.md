# kosd 参考

本页是 kosd 的行为与契约参考：对象模型、ABI、写入路径、控制面 API、扩展装载、设置/偏好/目录、调和与生命周期、身份与自身数据库。首页只保留读者入口与最小操作；构建与测试见[开发页](development.md)，安装与制品见[运维页](operations.md)，用例迁移与覆盖记录见[TESTING.md](../TESTING.md)。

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
`spec.package`/`config`/`template`/`hooks`/`chart`/`requires`/`volumes`（卷默认值）、C-66 的
`Application.spec.replicas`/`paused`、C-67 的 `Application.spec.resources`、
`status.resources` 与定义侧 `spec.resources`（包默认值），C-33 的
`status.retryCount`、`status.nextRetryAt`、`status.uninstall`、`status.previousApplied`
（上一成功版本的包摘要、配置与清单，回滚目标绑定它）与 `status.rollback`（用户回滚的
受理与结果），C-46 的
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
| `GET` | `/api/v1/programs` | 已安装程序的启动投影：会话可见、首次就绪的实例，含稳定引用、名称、命名空间、阶段与已发布 HTTP(S) 入口（C-119）；读失败按 C-12 说明原因 |
| `POST` | `/api/v1/plan-requests` | 三类差异、摘要与警告；不写任何对象 |
| `POST` | `/api/v1/apply-requests` | 接受期望对象集后执行；进度从对象本身读取 |
| `POST` | `/api/v1/action-requests` | 应用动作 `retry`/`orphan`/`confirm`/`restart`/`reinstall`/`rollback`/`stop`/`start`/`scale`；系统组件动作 `release`（KOSD-C-102）；202 已接受 + 动作记录引用 |
| `GET` | `/api/v1/pods/{namespace}/{name}` | 某应用的 Pod 运行态投影：只读，只含该应用工作负载的 Pod，每项带来源类型、观测时间与陈旧标记；停止的应用为空 |
| `DELETE` | `/api/v1/pods/{namespace}/{name}/{pod}` | 删除该应用的一个 Pod：按应用的角色写权限判定，重复提交按成功处理并各留一条审计；应用 spec、副本数、卷与入口不变 |
| `POST` | `/api/v1/instances/{namespace}/{name}/rollback-preflight` | 回滚预检：上一成功版本的包摘要、渲染摘要与清单数量，配置与清单差异、不可逆项与警告；不回读敏感配置值，不写任何对象（KOSD-C-120） |
| `POST` | `/api/v1/instances/{namespace}/{name}/uninstall-preflight` | 卸载预检：将撤除的工作负载、已接管入口、保留卷、不会修改的未接管资源与当前阻塞项，并给出它所判定的对象版本（KOSD-C-122） |
| `GET` | `/api/v1/instances/{namespace}/{name}/changes` | 实例变更记录：安装、升级、自动回滚、用户回滚与卸载的受理与结果，含实例引用、源/目标版本、时间与失败原因；只读，不提供重放入口（KOSD-C-123） |
| `POST` | `/api/v1/node-maintenance/preflight` | C-65 预检：受影响 node-local 应用与卷、预计停机时长、不可判定项；不写任何对象 |
| `POST` | `/api/v1/node-maintenance` | 摘除：预检不可判定时拒绝，否则写节点不可调度字段并记 `maintain`；202 已接受 + 节点引用 |
| `POST` | `/api/v1/node-maintenance/drain` | 停止之后驱逐：node-local 应用仍在运行时返回 409，驱逐只经运行内核的驱逐接口 |
| `DELETE` | `/api/v1/node-maintenance/{name}` | 恢复：撤销不可调度并记 `restore`；202 已接受 |

- 实例操作面三读：`rollback-preflight` 与 `uninstall-preflight` 按实例写权限判定且不写任何对象；
  `changes` 按实例可见性判定，实例删除后只允许其原所有者与全局 Owner 读取，同名重装不承接旧记录。
- 页面条目的修改入口可以按行判定：行判定项以 `rowWise` 与 `rows` 返回，入口只出现在该会话可写的行上；
  整项没有可写行时该项按只读呈现并给出原因，同页其他条目的入口不受影响（KOSD-C-53）。
- 系统组件的 `release` 一次性释放删除中且声明不可读的组件；组件未删除、声明可读或仍有依赖者时按三种可区分的原因拒绝，依赖者随错误列出。释放记录不写组件 spec，重复提交收敛到同一记录。
- 读投影每项带 `observedAt` 与 `stale`；陈旧阈值是 `controlplane.StaleThreshold`（2 分钟），所有来源共用。确知发现来源时，投影的 `sources` 列出全部上报的适配器标识。
- `GET /api/v1/programs` 只列首次就绪的实例；升级、回滚与卸载中的实例保留原阶段，卸载完成后随对象消失。每个实例的 Web 入口分 `Unpublished`（无已发布 HTTP(S) 入口）、`Unavailable`（入口已发布但目标应用不服务、应用暂停或证书未就绪）与 `Reachable`；目标应用 `Failed`、`health` 为 `Unavailable` 或 `Unknown` 时入口不可访问，入口可见性不代替入口自身的认证。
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
- 定义的卷默认值在创建时并入 `spec.volumes`：提交的卷名在前、定义声明而提交未带的卷名随后，
  按名去重；安装只写卷名，不创建卷对象。有效卷名集合是显式卷名与默认卷名的并集，预检与提交都按
  它判定卷引用权限：角色与卷归属先判，未获准时返回 403，不返回卷详情或冲突，也不写入（C-59、
  C-60）。授权通过后才按集合逐个查冲突：先看同名声明，再按卷的**实际绑定**判断它是否成立——迁移
  写下的绑定是 `status.boundClaim`，正常绑定时该字段为空（卷调和每次写状态都会删掉它），此时同名
  声明处于 `Bound` 即为该卷的绑定。绑定已指向另一声明时，旧的同名声明（即使带 `released`）属于
  有效迁移，不挡显式引用，工作负载只引用当前绑定；同名卷缺失、同名声明尚未 `Bound` 或带
  `released` 时，该声明没有可用绑定，不论默认还是显式都拒绝。没有这个冲突时，已存在的同名卷只能
  用显式卷名引用，默认卷名一律拒绝；两者都不存在时保留卷名等待用户建卷与绑定，安装不建卷也不建
  PVC。任一卷名冲突整次安装不写入，返回需用户操作且不可自动重试的错误并指出卷名与原因；读取存在性
  或绑定失败返回可重试错误，不按缺卷处理（C-122）。预检不预留卷，提交时按同一规则重新判定；集合
  安装的执行期还比对计划时判定过的卷所有者，任一卷名易主或新出现时整次写入以可重试冲突拒绝并需
  重新计划，依据未变的计划照常写入（C-59、C-60）。所有者在计划阶段两次读取之间转移也不会被漏掉：
  快照先于判定读取，转移要么被判定看见并拒绝计划，要么留在快照里使执行期比对失败。集合路径的创建
  同样先判定再物化，资源默认值仍只在单对象创建补齐（C-67）。定义更新不再改动已安装应用的卷集合，
  更新写入也不重新并入默认值；更新只增不减，提交缺省的已存卷名保留；执行期新增的未经判定卷引用、
  或请求写入的字段在计划后被他人改写时，整次写入拒绝并需重新计划，写入未触及的并发字段保留
  （C-05、C-59、C-60）。普通 spec 写入与升级都不删除卷：含删卷的升级被 C-34 的预检拒绝，独立删除
  卷走 C-39/C-122 的单独确认（默认保留 PVC）。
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
  逃逸目录的引用被拒绝。该目录来自控制面所在节点（`config/deploy` 以只读卷挂入容器，
  `pkg/install` 渲染同一份工作负载）；第一方系统应用与第三方扩展走同一目录与同一
  `SystemComponent` 通道，没有专用 API。操作步骤见[扩展装载入口](../README.md#扩展装载)。
- **声明**（C-18）：标识、版本、目标框架版本、十类贡献（对象类、控制器、能力、页面与动作、
  设置项、目录来源、发现适配器、诊断适配器、偏好结构、窗口应用）以及依赖（能力与组件，均带
  版本范围）。目标框架版本随声明装载，兼容判定属于独立契约。页面动作可用 `requiredRoles`
  声明精确角色集合：非空集合只准入列出的角色，`[]` 不准入任何角色，缺项时才沿用单值
  `requiredRole` 的精确匹配；两键并存或值不是合法角色数组时该动作所在整页作废，同一扩展的
  其他页面与设置项照常装载。`requiredRoles` 要求目标框架版本不低于 1.2，发行版同时服务
  1.1 与 1.2，仅面向 1.1 的既有制品仍按原声明装载。
- **激活**（C-28）：按依赖求不动点，只有能力基线与已激活组件能满足的依赖才算满足。依赖不满足
  时组件不可用、状态列出缺失项，且没有任何贡献生效；某一贡献类校验失败只让该类缺席，组件
  降级，其余类照常生效。
- **可见性投影**：`Registry` 只回答已激活声明里的贡献，未声明的一律不出现；能力清单是 C-09
  的八项基线加扩展能力（扩展能力名带扩展标识前缀）；页面按会话角色给出可见性判定；对象类
  解析供控制面判断某个扩展类是否正在被服务。使用角色集合或迁入 API 1.2 投影的页面按会话
  角色逐个过滤动作：不准入的动作连同引用它的条目入口整项省略，行式项目的写入口只出现在获准
  且有写权的行上，动作准入优先于目标写权。
- **窗口应用投影**：`Registry.Apps()` 与 `Registry.AppsOf(identifier)` 给出已激活组件的
  `App` 清单，并带上声明扩展、组件名、阶段与已验证的包摘要；卸载或停用后清单消失，
  升级到无效 `App` 声明、`App` 字段类型错误或 origin 准入失败的候选时，仍保留此前激活版本的清单、
  摘要、其余贡献与 origin claim，不发布候选贡献，组件状态和诊断报告候选版本的装载失败；各 `App`
  条目逐条校验并保留原数组下标，非对象条目或必填字段缺失只拒自身条目，合法条目与其他类照常生效；
  已服务版本的旧 origin 始终先于同轮候选竞争占位（不限于本轮已回退的组件），更早创建的竞争
  组件不能挤掉旧窗口，权威登记提交失败时持有旧 origin 的组件回退后旧归属仍保留（C-73、C-53、
  C-130）。已服务的 inventory 保留 writer 集合、读取范围与框架版本范围，origin claim 登记暂时
  不可读时保留旧窗口与已服务记录；只有完整记录了版本、框架范围与权限事实的记录才作为完整快照，
  缺任一项（含未区分显式空权限集合）仍从既有 Provider 与制品摘要恢复；旧制品暂不可恢复时库存
  原样保留并下轮重试，不写默认权限或页面投影，候选在 origin 冲突或权威 claim 拒绝时也不发布
  任何贡献、退为不可用并保持原库存与旧 claim；同 UID 的 Provider 查询失败只保留该组件的旧
  claim 与绑定，不改状态、不跨 UID、不挡停用卸载与正常退场；回退只过滤对外投影，失败候选
  不改写或删除持久库存中已服务的历史条目（含不合规历史 `App`），仅投影按当前权限 wire-name
  校验过滤，其旧 claim 仅保留归属；同名不同 UID 的重建按首次装载处理；升级预检共用同一判定
  但只读，只判声明、不写 origin claim；`GET /api/v1/apps` 把同一投影交给桌面。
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

停用、卸载与框架版本兼容已在本阶段实现：停用按 C-28 的覆盖规则判定，卸载写保留/释放清单
（C-29），框架版本预检在升级前运行（C-16）。组件删除仍先做依赖检查：被依赖者阻塞时对象
停在 Terminating；被阻塞期间的数据与工作负载处理不在本阶段。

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

C-32 的卷默认值同样属于 spec：`ApplicationDefinition.spec.volumes` 的每项是应用声明命名空间内
的一个卷对象名；容量、mobility、存储类与挂载点都不进定义，挂载点由翻译模板决定。创建应用时
把定义声明的卷名并入 `spec.volumes`（提交的在前，定义声明的随后，按名去重），安装不创建卷
对象——卷对象由用户按 C-38 创建。物化只发生一次：定义更新不改变已安装应用的卷集合，新安装
按更新后的定义取值。渲染用卷的实际绑定作为声明名：迁移写下的 `status.boundClaim`，没有迁移时
就是卷名本身；声明尚未创建时工作负载引用不到对应 PVC，应用不报告 Healthy。创建卷不等于恢复：
绑定与工作负载就绪都可观察之后，应用才回到 Healthy。定义声明空卷名时包被拒绝，因为那不是可
物化的卷名。安装按 C-122 的准入矩阵判定有效卷名集合（显式 ∪ 默认）：同名声明先查，它只有在
同名卷的实际绑定时才成立——迁移绑定为 `status.boundClaim`，正常绑定时该字段为空且同名声明
`Bound`；带 C-39 释放标记的声明不算绑定。同名声明存在而同名卷缺失、尚未 `Bound` 或带释放标记
时，默认与显式都被拒绝，提示导入并绑定后显式重试。没有该冲突时，既有同名卷只接受显式引用，默认
卷名一律拒绝，与卷主、历史或是否已绑定无关；两者都不存在时保留卷名，安装照常写入默认值，由用户
按 C-38 建卷并绑定。安装不改写卷或 PVC 的归属、绑定与数据。

应用调和器在应用对象上放自己的 finalizer 作为卸载门：删除请求到达后进入 `Uninstalling`，
逐个删除渲染过的下游对象并保留卷与 PVC；仍有对象存在时把阻塞清单、起始时刻与是否超过
10 分钟的 `stalled` 写进状态，投影因此能显示卡住与阻塞对象。`orphan` 动作放弃这些下游对象、
释放卸载门，结果由应用调和器写入 `kos-system` 的一份不可变应用弃置清单，而不是写进即将
消失的应用状态；清单在应用对象消失后仍可读。

健康从**已存储**的对象求值：渲染出的期望文档没有 status，读它会把每个工作负载
应用判成 Unavailable。内核没有 watch 源，阻塞与已就绪的应用都按有界间隔重新观察。

C-11 的能力需求比较按固定规则执行：先取满足版本范围的最高版本，再逐项比较保证；必需能力
完全缺失停在 `Pending`，能力存在但保证不足时照常安装并把 `能力.保证键` 列进失败条件与
Degraded 健康。能力来源是 `pkg/app.CapabilitySource`；`pkg/provider` 的目录与内核的 Provider
调和器把集群里 Provider 的已验证能力接入该来源（C-09、C-47）。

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

用户回滚（KOSD-C-120）与自动回滚是两条路径。`rollback-preflight` 把生效基线与上一份成功
基线作差，绑定目标包摘要与渲染摘要，并在没有上一成功版本、存在并发变更（阶段不是 Ready、
回滚在跑、声明的卷已迁移到别的声明）、配置不可恢复或涉及不可逆项时给出带分类的拒绝。
用户确认走 `action-requests` 的 `rollback`，须同时给出目标渲染摘要与生效渲染摘要：任一在
受理前变化都按 409 拒绝，受理后调和器再判一次。受理先写 `Upgrading` 与 `status.rollback`，
下一轮应用上一成功版本的清单并撤除新版本独有的对象，成功后 `status.applied` 回到该版本、
被替换的版本进入 `status.previousApplied`；回滚前的 spec 摘要留在 `status.rollback.specDigest`
上，该 spec 未再写入前调和不会把它读成新的升级请求。应用失败时重新应用发起前的版本并保留
原因，恢复也失败才进入 `Failed`，任何情况下都不写成 `status.upgrade.rolledBack`。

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
- 实例变更记录（KOSD-C-123）落在同一数据库的 `instance_changes` 表：安装、升级、自动回滚、
  用户回滚与卸载各记受理与结果，含实例 UID、命名空间与名字、所有者、写入时的可见性、源/目标
  包摘要、时间、失败原因与操作者。记录不落配置值；同一逻辑变更以去重键只存一行，调和器的
  重复轮次不会让表增长。控制面只提供只读路由，不提供从记录重放操作的入口。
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

健康端点、登录与首个 Owner 的领取免登录会话。其余路由都要求 `Authorization: Bearer <token>`：
账号会话门校验会话，适用的应用入口还接受应用令牌；终端 `attach`/`input` 不走账号会话门，只接受
终端令牌（`pkg/kernel/gate.go` 在账号门前挂载）。`identity.Authorizer` 把 `pkg/access`
的 C-59/C-60 规则接到控制面 API：Guest 只读；Member 只写自己拥有的应用、入口、卷、备份策略、
恢复作业与卷迁移；Owner 写全部。可见性谓词（`Application.spec.visibility`）只过滤面板读取，
不改变入口可达性；`spec.owner` 由 API 以会话身份写入且不可变，只有全局 Owner 能转移；跨所有者
卷引用与备份策略选择器在写入时被拒绝。扩展对象的写角色取声明的 `objectWriters`，未声明时只由
Owner 写。每类写操作同时向 `identity.Audits` 追加一条审计记录（C-14）。

