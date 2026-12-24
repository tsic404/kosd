# 镜像发布与取得

本页是三个镜像的发布与获取指南：控制面 `ghcr.io/tsic404/kos-control-plane`（`kosd`）、节点代理
`ghcr.io/tsic404/kos-node`（`kos-node`）与桌面 BFF `ghcr.io/tsic404/kos-dashboard`
（`kos-dashboard`）。三个仓的 `.github/workflows/ci.yml` 各自在 `check` 作业通过后运行发布作业。
合入工作流不会自动创建 `v0.1.0` 等版本标签，也不代表这些镜像已经发布或完成首次公开设置；按本页
推送并设置后才可匿名拉取。

## 发布口径

| 事件 | 写出的标签 |
| --- | --- |
| `push` 到 `main`，或只在默认分支 `refs/heads/main` 上执行的 `workflow_dispatch` | `sha-<7 位提交>` 与 `main` |
| 显式推送 `v*` 标签（如 `v0.1.0`） | 同名版本标签（如 `v0.1.0`）；不写 `main` 或 `sha-<7>` |

`main` 推送分两步发布：

- `publish`：`sha-<7 位提交>` 不存在时用 `Dockerfile` 构建并推送；已存在时直接复用原 manifest，
  不重新构建。同一提交的重跑或再次手动发布保持首次 digest，不覆写提交标签。
- `publish-main`：串行执行，每次运行都读取默认分支当前 head，把 `main` 改挂到该 head 对应的已
  发布 `sha-<7 位提交>` manifest；该 head 的提交镜像尚未发布时保持 `main` 不变，等它自己的发布
  或下一次运行推进。因此 `main` 只取决于运行时的默认分支 head，与哪个 run 的作业最后执行无关；
  旧提交重跑也只会把 `main` 对齐到当前 head，不会回退。

版本标签不重新构建镜像，而是把该提交已发布的 `sha-<7 位提交>` manifest 原样改挂为同名版本标签
（`docker buildx imagetools create --prefer-index=false`）。因此同一提交的 `:v0.1.0`、`:main` 与
`:sha-<7 位提交>` 是同一 digest；重新构建会写入新的镜像创建时间，digest 不再相等。

版本标签依赖已经发布的 `sha-<7 位提交>`：要发布新版本，先把提交合入 `main` 并等该次发布成功，
再显式推送 `v*` 标签。提交没有对应的 `sha-<7 位提交>` 时发布作业失败，不会发布未经 `main` 构建
的镜像。只完成 `main` 推送不会创建 `:v0.1.0`，按版本引用部署或安装前必须推送对应标签。

队列口径：`pull_request` 沿用按 PR 取消旧运行；`push` 与手动触发按提交区分并发组，连续推送的
A/B/C 各自运行 `check` 与 `publish`，中间提交不会被新推送挤掉，事后可为其补打版本标签。
`publish-main` 的并发组只有一个 pending 槽，但它的替换按作业入队顺序而非提交新旧；由于每个运行
的作业都先读当前 head 再推进该 head 的 `sha-<7>`，即使 `C` 的作业先入队、被后入队的 `B` 替换，
`B` 运行后仍会把 `main` 推进到 `C` 的 digest，无需再次推送或重跑 `C`。

`workflow_dispatch` 只在默认分支上发布，口径与 `main` 推送相同，用于自动发布失败后的手动重试；
在其他分支或标签上手动触发时发布作业跳过。`pull_request` 只运行 `check`，不发布。发布作业用
`GITHUB_TOKEN` 登录 `ghcr.io`，作业权限为 `contents: read` 与 `packages: write`，不需要新增
secret。

## 核对 digest

每次发布都在作业日志与 `$GITHUB_STEP_SUMMARY` 输出 manifest digest：

- 新建提交镜像从 `docker buildx build --metadata-file` 的 `containerimage.digest` 读取；
- 复用提交镜像、`main` 与版本标签从 GHCR 读回的 `docker buildx imagetools inspect` manifest
  digest 读取。

日志与 summary 给出 `ghcr.io/tsic404/<image>@sha256:<hex>` 以及各标签对应的同一 digest。拉取后
用本地读回核对：

```bash
docker pull ghcr.io/tsic404/kos-control-plane:v0.1.0
docker inspect --format '{{index .RepoDigests 0}}' ghcr.io/tsic404/kos-control-plane:v0.1.0
```

`kosd` 安装渲染的默认引用是 `ghcr.io/tsic404/kos-control-plane:v0.1.0`
（`pkg/install` 的 `install.DefaultImage`）；`kos-node` 与 `kos-dashboard` 分别是
`ghcr.io/tsic404/kos-node:v0.1.0` 与 `ghcr.io/tsic404/kos-dashboard:v0.1.0`。这些版本引用要求
对应 `v0.1.0` 标签已按上文发布；`kosadm` 的能力索引按控制面镜像的 digest 登记，读取这里输出的
值。

## 首次推送后把 GHCR 包设为 public

GHCR 新建的容器包默认私有，即使仓库是 public。三个仓库各自第一次成功推送后，维护者需要分别把
`kos-control-plane`、`kos-node`、`kos-dashboard` 三个包设为 public；每个包做一次，后续推送沿用
同一可见性。GitHub Packages 的 REST API 没有设置容器可见性的接口，请使用包设置页面：

1. 在 GitHub 搜索并打开对应包的页面，点右侧的 **Package settings**。
2. 在页面底部的 **Danger Zone** 点 **Change visibility**，选择 **Public**，输入包名确认。

官方步骤见 GitHub 文档
[Configuring visibility of packages for your personal account](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility#configuring-visibility-of-packages-for-your-personal-account)。

这一步完成前，无凭据的干净主机拉取会失败，即使发布作业已经成功；完成之后匿名拉取才成立。

## 本地构建

本地仍可按各仓 `Dockerfile` 构建，例如 `kosd` 的 `docker build -t kos-control-plane:local .`。
尚未发布的版本继续本地构建，再通过 `kosadm` 的 `--image`、`--node-agent-image` 指向实际可拉取
的引用。
