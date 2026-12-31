# kosd 安装与制品

本页给出控制面的取得、安装形态、制品、数据库与运行前置。首页的[最小安全操作](../README.md#最小安全操作)是本地冒烟，不代替这里描述的安装。

## 安装形态

C-54 的三种形态共用一条流程（`pkg/install`）：预检、命名空间、对象定义、权限、控制面工作负载、
就绪、首个 Owner；安装窗口在前后两个快照之间按写入者归属判定（C-15），注入失败可回滚。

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
- 运行内核读取预览密钥环（`kosd-instance-preview-keys`）时使用控制面工作负载自身的
  in-cluster ServiceAccount 访问控制面集群，与被管集群的 `KUBECONFIG` 客户端分开；
  承载侧该 Secret 不可读时预检与确认分别返回 `503 instancePreflightUnavailable` 与
  `503 instanceConfirmationUnavailable`，不回退到被管集群同名对象（KOSD-C-140）。
- 安装窗口判定被管集群；控制面集群只接收本次安装自己的命名空间与上述对象。
- 卸载按形态分两侧：控制面集群删除工作负载、Service 与该 Secret，被管集群删除控制面身份的
  ServiceAccount、权限与对象定义（`UninstallConfig.ControlPlaneCluster`）；`kosadm uninstall`
  输出六类遗留清单，救援只读。
- 首个 Owner 在 `first-owner` 步骤创建：已有集群与引导安装的新账号由安装输出给出一次性口令，
  已存在的账号不再发新口令；外置控制面形态不给出口令，只开启一次性领取窗口（C-68）——
  安装完成时开窗、固定三十分钟后关闭，只接受控制面主机回环地址的请求，首次领取时生成并返回
  口令，随即关窗，同一安装的第二次领取被拒绝。


## 控制面制品

控制面是一个可执行进程与一个镜像，进程入口在 `cmd/kos-control-plane`：它把对象 API、账号与
会话、设置域、目录来源、页面外壳、窗口应用投影与扩展装载装配成一个进程，并周期性重跑扩展
装载以刷新贡献投影。页面外壳的装配入口是 `pkg/panel`：进程与验收 harness 都调用它，
所以两者注册的读取器是同一张表；kos-diagnostics 的读取器在这里按产品标识注册，页面本身
仍只随激活声明出现与消失。

### 构建镜像

```bash
docker build -t kos-control-plane:local .
```

镜像需要以 `pkg/install` 渲染的引用（`install.DefaultImage`，即
`ghcr.io/tsic404/kos-control-plane:v0.1.0`）提供，安装才会直接拉取。`main` 推送只写
`sha-<7 位提交>` 与 `main`；要使用这个固定版本引用，须在对应提交已由 `main` 推送发布后再显式
推送 `v0.1.0` 标签，并按[发布页](release.md)完成首次公开设置。尚未发布的版本用 `--image` 指定
实际可拉的镜像。节点没有出网时，镜像经
`docker save | ctr import` 旁路导入，`imagePullPolicy` 取默认的 `IfNotPresent` 即可命中。

同一个镜像还带 `kos-backup`：策略的 CronJob 以 `kos-backup trigger --namespace … --policy …`
启动，安装的 `--backup-image` 因此可以指向本镜像的同一摘要。该入口只确认计划时刻，不读写卷
数据；复制与摘要由控制面进程的工作进程执行（C-42、C-57）。

### 部署

`config/deploy/kos-control-plane.yaml` 由 `pkg/install` 的渲染结果生成，两者由
`pkg/install/deploy_test.go` 钉在一起：同一镜像、单副本与 `Recreate` 策略。它不是独立安装器：
清单引用的 `kos-credential-server` 与 `kos-credential-client-ca` Secret 由安装创建，直接
`kubectl apply -f config/deploy/` 会因缺少这两个 Secret 无法启动控制面。完整安装走
`kosadm install`（见 [README 的安装一节](../README.md#安装)）。

控制面每个装载轮次重读 `-packages` 指定的目录（默认 `/var/lib/kosd/packages`）。
在获授权的测试集群投递、装载、确认激活和清理扩展包，请从[扩展装载入口](../README.md#扩展装载)开始。

健康探针在安装后经 Service 读取：

```bash
kubectl -n kos-system port-forward deploy/kos-control-plane 8080:8080 &
curl -s localhost:8080/api/v1/system/health
```

返回 `200` + `ok` 或 `degraded`，或 `503` + `unavailable` 与原因；`degraded` 是已测量但降级，
`unavailable` 才是不可测。没有会话也可读。

### 数据库

控制面数据库的落点按交付形态不同：

- **本地冒烟**（[首页最小安全操作](../README.md#最小安全操作)）：`-database` 指向运行机器上的
  临时路径，不需要 StorageClass，也不承担安装形态的账号数据。
- **`config/deploy/` 静态清单**：数据库放在命名空间的 PVC `kos-control-plane-data` 上，由集群
  默认 StorageClass 供给，挂进 `/var/lib/kosd/data`，所以重建 Pod 后账号、会话、偏好与审计
  保留；节点本地后端会把 Pod 固定到数据所在节点：该节点不可调度时替代 Pod 保持 Pending，
  不会在另一节点以空库就绪。声明按命名空间隔离，同一节点上的不同安装不共用数据库。
- **正式 `kosadm install`**：`--identity-database` 指向控制面节点上的文件，安装以该文件的目录
  渲染 `hostPath` 并把控制面固定到该节点；控制面用同一绝对路径挂载（`-database`），首个 Owner
  写在这个库里，不使用静态清单的 PVC。库文件必须在控制面节点的文件系统上，节点是容器时要把
  该目录映射进节点。

扩展包目录是另一块只读卷，仍从控制面所在节点投递。
