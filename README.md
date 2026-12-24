# kosd

KOS 平台项目：控制面守护进程 — 对象模型、控制面 API、调和、扩展装载、身份、审计、设置项接口、目录来源、诊断适配器。

KOS 是运行在 Kubernetes 上的 homelab 操作系统。「kosd」有两种用法：说「kosd 框架层」时指契约层
（运行内核 / 框架层 / 功能包 三层承载中的中层），说「kosd 项目」时指实现该层的交付物，即本仓。
本仓是 **kosd 框架层**的实现：内核对象模型、归属标记、扩展接口与 ABI 的实现骨架。

设计依据是 `tsic/kos-design` 仓的 `kosd/`（范围、契约、验收、决策记录）；契约以
`kosd/02-contracts.md` 为准，改名依据是 `kosd/adr/ADR-037-framework-layer-rename.md`。

## 当前状态与边界

- 本仓交付控制面进程与镜像定义：十类内核对象、双版本 ABI、控制面 API、通用调和、扩展装载
  （包摘要、声明、十类贡献、依赖激活、停用与卸载、框架版本兼容）、应用渲染与生命周期、入口与
  证书状态、升级回滚与漂移仲裁、备份与恢复、卷迁移、本地账号与会话、设置/偏好/目录、诊断适配器、
  安装、卸载与救援。
- 内核只装载声明；第一方产品面由各实现仓以扩展包交付（例如文件管理产品的窗口、暴露卷偏好与
  自有数据面在 `tsic404/kos-filemanager`）。Provider 的能力验证由 `kos-conformance` 交付，
  本仓只消费 Provider 状态。
- 安装窗口按写入者归属判定，注入失败可回滚，跨集群凭据只存在控制面一侧；首个 Owner
  按形态交付：已有集群与引导安装的新账号从安装输出取得一次性口令，已存在账号不再发新口令，
  只有外置控制面形态用一次性领取窗口。卸载输出六类遗留清单，救援只读。具体形态见
  [运维页](docs/operations.md#安装形态)。
- 本仓不发布预构建二进制。控制面镜像由 CI 在 `main` 推送时发布
  `ghcr.io/tsic404/kos-control-plane:sha-<7 位提交>` 与 `:main`，显式推送 `v*` 标签时再改挂同名
  版本标签；`pkg/install` 渲染的默认引用 `ghcr.io/tsic404/kos-control-plane:v0.1.0` 需要
  `v0.1.0` 标签已发布。首次推送后还需由维护者把 GHCR 包设为 public，匿名拉取才成立；标签、
  digest 与这一步见[发布页](docs/release.md)。安装由 `kosadm` 交付。
- 完整行为、字段和契约见[参考页](docs/reference.md)；本页只给读者入口和最小安全操作。

## 取得与前置

源码：

```bash
go build ./cmd/kos-control-plane            # 控制面进程
docker build -t kos-control-plane:local .   # 镜像，含 kos-control-plane 与 kos-backup
```

运行需要：

- 一个 Kubernetes 集群；本仓 CI 用 envtest 1.37.0 的 kube-apiserver 与 etcd，本文冒烟用
  一次性 k3d 1.35 集群。
- `kos-system` 命名空间、控制面 ServiceAccount 与 `config/deploy/` 中的 ClusterRole 和
  ClusterRoleBinding（正式安装由 `kosadm install` 创建）。
- 扩展包目录 `/var/lib/kosd/packages`、审计日志目录 `/var/log/kubernetes/audit`、
  应用令牌目录 `/var/lib/kos/app-tokens`（部署清单以 hostPath 挂入）。
- 数据库的落点按形态不同：本地冒烟用 `-database` 指向本地路径，不需要 StorageClass；
  `config/deploy/` 静态清单用 PVC `kos-control-plane-data`，需要默认 StorageClass；
  正式 `kosadm install` 用 `--identity-database` 把控制面节点上的 hostPath 库挂进工作负载
  并固定节点，不使用该 PVC。
- 免登录会话的入口是健康端点、登录和外置形态的首个 Owner 领取；终端 `attach`/`input` 只接受
  终端令牌，其他入口使用账号会话（适用的应用入口也接受应用令牌）。

## 最小安全操作

只在一次性、可删除的测试集群执行；不要在现有业务集群运行。把整块保存为脚本执行
（例如 `bash smoke.sh`）：`set -eu` 让创建或任一步失败立即停止；只有 `k3d cluster create`
成功后才置 `created=1`，`trap` 仅在此后删除集群，创建失败不按名称删除任何集群。
`KUBECONFIG` 在创建集群之前指向本次私有临时目录，因此 k3d 不改写日常 kubeconfig 或当前上下文。
示例端口 38054；若被占用，换一个空闲端口并同步进程与 `curl`。

```bash
set -eu
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="kosd-doc-smoke-$$"
port=38054
created=0
trap 'if [ -f "$work/control-plane.pid" ]; then kill "$(cat "$work/control-plane.pid")" 2>/dev/null || true; fi; if [ "$created" = 1 ]; then k3d cluster delete "$cluster" >/dev/null 2>&1 || true; fi; rm -rf "$work"' EXIT

# 1. 一次性集群与单上下文 kubeconfig
k3d cluster create "$cluster" --no-lb --wait
created=1
kubectl get nodes   # 应只列出本次创建的集群节点

# 2. 十类对象定义
kubectl apply -f config/crd/
kubectl create namespace kos-system
kubectl api-resources --api-group=kos.tsic.top --no-headers | wc -l
# 10

# 3. 构建并在后台启动；二进制、数据库与日志都在本次私有目录
go build -o "$work/kos-control-plane" ./cmd/kos-control-plane
mkdir -p "$work/packages" "$work/data"
"$work/kos-control-plane" -kubeconfig "$KUBECONFIG" -address "127.0.0.1:$port" \
  -database "$work/data/kos.db" -packages "$work/packages" \
  -token-table-dir "" > "$work/control-plane.log" 2>&1 &
echo $! > "$work/control-plane.pid"

# 4. 等服务就绪后查询；30 秒仍无响应就读日志并停止
code=""
for i in $(seq 1 30); do
  code=$(curl -s -o "$work/health.json" -w '%{http_code}' \
    "http://127.0.0.1:$port/api/v1/system/health" 2>/dev/null || true)
  [ -n "$code" ] && [ "$code" != "000" ] && break
  sleep 1
done
echo "$code"; cat "$work/health.json"
# 200
# {"status":"ok","state":{"readOnly":false},"protection":{"measurable":true,"degraded":false}}

# 5. 正常退出；EXIT trap 停进程、删除本次集群（created=1）和私有目录（含编译的二进制）
```

健康端点按 HTTP 状态和 `status` 判读，不把“有响应”当成正常：

| HTTP | `status` | 含义 |
|---|---|---|
| `200` | `ok` | 降级保护已测量且未降级。 |
| `200` | `degraded` | 保护已测量，实时监听已降级；这是可用判定，不是正常。 |
| `503` | `unavailable` | 保护无法测量；`reason` 说明原因，不能当作健康。 |

本次实测 `200` 与 `ok`；`degraded` 与 `unavailable` 的分支由
`pkg/controlplane/degradation.go` 定义，并由
`pkg/controlplane/controlplane_degradation_cover_test.go` 的
`TestHealth__neverReportsOkFromAnUnmeasuredProcess` 覆盖。

## 安装

正式安装走 `kosadm install`（见 [`tsic404/kosadm`](https://github.com/tsic404/kosadm)）：
`--definitions` 指向本仓 `config/crd`，`--image` 指向实际控制面镜像，`--identity-database` 与
`--control-plane-node` 固定首个 Owner 所在的库与节点。三种形态（已有集群、引导安装、外置控制面）
和完整参数见[运维页](docs/operations.md#安装形态)。

`config/deploy/` 是 `pkg/install` 渲染结果的一致副本，不是独立安装器：直接 apply 它不会创建
`kos-credential-server` 与 `kos-credential-client-ca` Secret，控制面因此无法挂载私钥入口；
完整安装请用 `kosadm install`。

## 文档导航

| 需要 | 读 |
|---|---|
| 对象模型、ABI、写入路径、控制面 API、扩展装载、设置/目录、调和与生命周期、身份 | [docs/reference.md](docs/reference.md) |
| 源码布局、构建与测试命令、覆盖率口径、集成套件 | [docs/development.md](docs/development.md) |
| 安装形态、制品、数据库、包目录、健康与部署 | [docs/operations.md](docs/operations.md) |
| 用例迁移、逐条去向、覆盖与取证记录 | [TESTING.md](TESTING.md) |

## 布局

目录与包职责见[开发页](docs/development.md#布局)。

## 对象模型

十类对象、scope、status 与 `spec` 字段的契约来源见[参考页](docs/reference.md#对象模型)；
本仓不发明线格式。

## ABI

双版本、存储版本与无转换 webhook 的约束见[参考页](docs/reference.md#abi)。

## 标记

C-02 的归属、放弃、释放与有效性标记见[参考页](docs/reference.md#标记)。

## 写入路径

写入者分配、准入、409 冲突与接管/释放/放弃见[参考页](docs/reference.md#写入路径)。

## 控制面 API

浏览器与扩展的唯一读写入口、路由表与错误包络见[参考页](docs/reference.md#控制面-api)。

## 扩展装载

在已就绪、经授权、隔离且可复位的测试集群中，按[装载和清理指南](docs/extension-loading.md)操作。
未满足指南前置时，不开始投递、装载或删除。

这是扩展包投递、装载、激活确认与清理的唯一公开操作指南。各应用 README 只链接到本节，不复述共通步骤。
桌面与文件、外部动作应用需要装载或撤出同类扩展包时也遵循这一分工；各自的部署与用户任务仍按本应用文档。

包摘要、声明、十类贡献、依赖激活、停用/卸载与删除门见[参考页](docs/reference.md#扩展装载)。

## 设置、偏好与目录

设置域、偏好分域与目录来源的写入规则见[参考页](docs/reference.md#设置偏好与目录)。

## 调和与状态轴

单轮预算、`Reconciled` 三值与健康优先级见[参考页](docs/reference.md#调和与状态轴)。

## 应用渲染与生命周期

配置结构、渲染、重试、停止/启动/重启/扩缩容与卸载门见[参考页](docs/reference.md#应用渲染与生命周期)。

## 升级、回滚与外部改动仲裁

三步升级、不可逆拒绝、回滚与漂移策略见[参考页](docs/reference.md#升级回滚与外部改动仲裁)。

## 账号、会话与自身数据库

本地账号、会话边界、首个 Owner 与审计流见[参考页](docs/reference.md#账号会话与自身数据库)。

## 安装形态

已有集群、引导安装与外置控制面的差异见[运维页](docs/operations.md#安装形态)。

## 构建与测试

命令见[开发页](docs/development.md#构建与测试)；用例清单见[TESTING.md](TESTING.md)。

### 覆盖率口径

语句覆盖率的指标、范围、排除项与门禁见[开发页](docs/development.md#覆盖率口径)。

## 控制面制品

镜像、部署清单、扩展包目录与健康探针见[运维页](docs/operations.md#控制面制品)；镜像的 GHCR
发布、标签与 digest 见[发布页](docs/release.md)。
