# Kontinue

[English](README.md) · 简体中文 · [文档站源码](https://github.com/lingdie/kontinue-website)

Kontinue 在 Kubernetes 上运行有状态的 Agent 沙箱。默认的 gVisor 平台 `systrap` 可以在没有 `/dev/kvm` 的 Linux 工作节点上运行。沙箱可以挂载 NFS 工作目录，在一个节点挂起，再到另一个兼容节点从原来的进程状态继续执行。你也可以把运行中的沙箱分叉，或把已完成初始化的应用保存为可复用的内存模板。[Kubernetes 安装指南](deploy/production/README.md) · [双节点 NFS 恢复验证](docs/SHARED_VOLUMES.md#mount-loss-and-worker-upgrade-verification)

## Kontinue、OpenSandbox 与 E2B 对比

以下部署要求和功能依据各项目的文档核对，核对日期为 2026 年 12 月 3 日。

### 部署

| 平台 | 部署方式 | 沙箱工作节点要求 |
| --- | --- | --- |
| Kontinue | 自托管 Kubernetes，通过 Helm 部署，使用 PostgreSQL、Redis 和 S3 兼容对象存储。 | 需要能配置 gVisor、containerd 和 Kontinue CRI shim 的 Linux 节点。默认使用 `systrap`，无需嵌套虚拟化。[节点准备](deploy/production/README.md#prepare-the-cluster) |
| OpenSandbox | 自托管 Docker 或 Kubernetes，可选择运行时。 | 普通容器和使用 `systrap` 的 gVisor 都可以在无 KVM 的节点运行。基于 Firecracker 的 Fast Sandbox 要求工作节点提供 `/dev/kvm`。[运行时选项](https://open-sandbox.ai/guides/secure-container) · [Firecracker 节点要求](https://open-sandbox.ai/architecture/fast-sandbox/firecracker) |
| E2B | E2B 托管云、部署在自有 VPC 的托管服务（BYOC），或自托管 E2B Runtime。 | 托管云的宿主机由 E2B 管理。自行部署 Firecracker 运行时需要能访问 KVM 的 Linux 宿主机。[BYOC](https://docs.e2b.dev/byoc.md) · [自托管要求](https://github.com/e2b-dev/runtime/blob/main/DEV-LOCAL.md) |

Kontinue 在 amd64 和 arm64 上分别做过基准测试。要从内存快照恢复进程，目标节点的架构、CPU 特征和 runsc 版本都必须与源节点兼容。[恢复条件](deploy/production/README.md#upgrade-workers-with-active-guests)

### 功能

| 功能 | Kontinue | OpenSandbox | E2B |
| --- | --- | --- | --- |
| 恢复运行中的进程 | gVisor 保存进程检查点，可在兼容节点上恢复。 | Fast Sandbox 可恢复虚拟机内存。BatchSandbox 的默认快照保存根文件系统，可选的 QEMU 模式还会保存客体内存。[暂停与恢复](https://open-sandbox.ai/guides/pause-resume) | 暂停和恢复时保留内存与文件。[持久化](https://docs.e2b.dev/sandbox/persistence.md) |
| 从运行现场分叉 | 一次 fork 请求可创建多个子沙箱，并为每个分支单独设置 CPU 和内存上限。[fork 实现](internal/apiserver/fork.go) | Fast Sandbox 可对运行中的沙箱创建快照，再从快照创建新沙箱。[快照流程](https://open-sandbox.ai/architecture/fast-sandbox/checkpoints) | 一次 fork 调用即可从同一份内存快照创建多个子沙箱。[fork 接口](https://docs.e2b.dev/sandbox/fork.md) |
| 多个沙箱共享文件 | 工作节点挂载同一份 NFS 导出，沙箱可以只读或读写方式挂载卷。[双节点 NFSv4.0 实测](docs/SHARED_VOLUMES.md#recorded-workload-on-2026-12-01) | Kubernetes 容器工作负载支持挂载 PVC。Fast Sandbox 适配器目前会拒绝挂载卷的请求。[各后端的卷支持](https://open-sandbox.ai/architecture/#_5-3-volumes) | E2B Volumes 支持跨沙箱共享，目前处于邀请测试阶段。[卷文档](https://docs.e2b.dev/volumes.md) |
| 在沙箱内使用 GPU | 当前仅支持 CPU。[支持范围](docs/ARCHITECTURE.zh.md) | Kubernetes 容器后端将 GPU 请求映射为 GPU 节点上的扩展资源。[Kubernetes 运行时](https://open-sandbox.ai/architecture/#_4-2-kubernetes-runtime) | 仅支持 CPU，BYOC 也一样。[GPU 常见问题](https://docs.e2b.dev/faq/gpu-support.md) |

### 性能

M1 基准从客户端发出创建请求开始计时，直到客户端通过网关收到沙箱内服务的首次 HTTP 探测响应。每个部署测三轮，每轮 200 次，每批并发 10 次。下表汇总三轮的成功请求计算分位数，并单列成功次数。

| M1 测试环境 | 成功次数 / 尝试次数 | P50（ms） | P90（ms） | P99（ms） |
| --- | ---: | ---: | ---: | ---: |
| Kontinue（gVisor） | 600 / 600 | 329.4 | 641.6 | 1,021.7 |
| OpenSandbox Fast Sandbox（Firecracker） | 596 / 600 | 637.8 | 866.5 | 1,495.4 |

Kontinue 使用 GitHub 托管的 4 vCPU 虚拟机，OpenSandbox 使用具有 96 个逻辑 CPU 的 KVM 宿主机。两边的客体镜像、SDK 和网络策略也有差异。按单轮看，三轮中有两轮是 OpenSandbox 的 P99 更低。[复现 M1 测试](benchmark/README.md#opensandbox-m1-workload)

E2B 公布的是另一种测试。在一台双路 NVIDIA Vera 服务器上，E2B Embed 串行热启动沙箱耗时 50 ms。要与上表比较，还需要对 E2B 使用相同的并发数，并同样计时到客户端收到客体的首次 HTTP 响应。[E2B 测试方法](https://e2b.dev/resources/nvidia-vera-brings-faster-compute-to-e2b-sandboxes)

## 从一份内存模板创建两个沙箱

仓库示例启动一个服务，在内存里建立索引、生成随机标记，并把计数器置零。预热脚本收到服务的 HTTP 响应后返回。Kontinue 将此时的进程保存为模板，释放构建沙箱，再从同一个模板 ID 创建两个独立沙箱。下面是一次本地 Kind 集群的输出。

```text
Clone  Request      Bake marker       Hits  Index lookup
A      GET  /state  33ce91d22ab6d8b0     0  42
B      GET  /state  33ce91d22ab6d8b0     0  42
A      POST /inc    33ce91d22ab6d8b0     1  42
B      GET  /state  33ce91d22ab6d8b0     0  42
```

A 和 B 返回相同的随机标记，说明它们继承了同一次初始化的结果。在 A 中把计数器加一，B 仍然是零。示例还会检查两个沙箱各自的 ID 和访问令牌。[在 Kind 上复现](#本地-kind-集群) · [示例源码](examples/demo_memory_template.py)

**创建模板。** `POST /v1/templates` 在构建沙箱里运行预热脚本，通过 Kubelet Checkpoint API 请求检查点。Kontinue 的 CRI shim 把请求转发给节点守护进程，守护进程冻结客体工作负载并调用 `runsc checkpoint`。Arena 把内存镜像按 2 MiB 分块，以内容寻址方式保存。[模板构建实现](internal/apiserver/template.go) · [Kubelet Checkpoint API](https://kubernetes.io/docs/reference/node/kubelet-checkpoint-api/)

**从模板克隆。** 每次调用 `POST /v1/sandboxes` 都会分配一个 Carrier 槽位，并在独立的 gVisor 沙箱里恢复快照。预热的 Carrier 已拥有 Pod IP 和网络命名空间。模板固定在本地时，恢复视图可以用硬链接引用快照文件。客体内的 `ktd` 先绑定新实例的身份和凭据，再解冻进程。激活完成后控制面才发布路由。[从模板到沙箱](docs/TEMPLATE_TO_SANDBOX.zh.md)

## 核心组件

Kontinue 分别管理租户沙箱与承载沙箱的 Kubernetes 基础设施。

- **API Server** 管理生命周期状态、幂等创建、节点选择、检查点、恢复与模板构建，并校验执行代次后发布路由。
- **Gateway** 通过 Redis 查询路由、检查是否允许流量进入。沙箱已挂起时，网关把同时到达的唤醒请求合并为一次恢复，再把 HTTP、WebSocket 和 SDK 流量转发给客体。
- **Carrier Pod** 是预先创建的 Kubernetes Pod。替换内部沙箱时，保留 Pod UID、CNI 网络命名空间、Pod IP，以及 kubelet 识别的容器身份。
- **`kontinued`** 是节点守护进程，管理 Carrier 槽位、快照恢复视图、gVisor 激活、恢复日志和槽位释放，并上报路由就绪状态。
- **Arena** 按快照所在位置选择恢复方式。L1 使用固定在 tmpfs 上的视图，L2 从本地内容寻址存储（CAS）还原分块，L3 通过 ArenaFS 按需从其他节点或共享对象存储读取。
- **`ktd`** 是客体内的 PID 1。其 HeldInit 流程校验执行代次、注入租户状态、重置客体身份，最后解冻工作负载。
- **Flight Recorder** 在本地保留有容量上限的 span 缓冲区。Go 和 Rust 组件使用相同的记录格式，`ktctl trace` 和项目主页可据此展示分布式调用的瀑布图。

本地查看链路无需外部采集器。HTTP 请求携带 W3C `traceparent`，响应返回 `X-Trace-ID`。关键 span 记录沙箱、快照、执行代次、槽位、节点、恢复方式和 Arena 层级。

## 一次沙箱创建的生命周期

流程从 `POST /v1/sandboxes` 开始，到客体路由可接收流量为止。

1. 调用方提交模板或基础镜像，以及资源限制、环境变量、卷和幂等键。
2. API Server 持久化一条 `CREATING` 记录，设置 `ExecutionID=1` 并分配生命周期标识。
3. 调度器先检查硬件兼容性，再按快照与节点的距离排序，从 Redis 认领空闲 Carrier 槽位。池中没有空闲槽位时，可通过 Kubernetes 创建新的 Carrier。
4. API Server 在节点守护进程上调用 `ActivateSlot`。守护进程准备 L1、L2、L3 恢复视图或冷启动环境，由 gVisor 包装器在 Carrier 的网络命名空间内启动客体。
5. `ktd` 执行 HeldInit，校验本轮生命周期的执行凭据，注入租户环境，重置客体身份并恢复工作负载。
6. 节点报告激活完成。API Server 将 `RUNNING` 写入 PostgreSQL，再按 `ExecutionID`、槽位身份和生命周期标识校验并发布 Redis 路由。
7. 调用方收到沙箱信息和访问令牌，后续请求经 Gateway 直接转发给客体。

挂起时，系统先停止向旧路由送入新请求，等在途请求排空后才建立检查点。检查点包含一份清单和按 BLAKE3 寻址的非零 2 MiB 分块。恢复时先递增执行代次，再恢复进程并发布新路由，防止较早的生命周期覆盖新状态。

## 架构导览

Ilograph 模型描述资源归属、外部依赖、沙箱创建、已有路由上的请求转发、自动恢复、挂起、模板构建、运行时拓扑和分层恢复。时序说明标出了关键状态转换所对应的源文件和行号。[中文模型](ilograph.zh.yaml) · [英文模型](ilograph.yaml)

独立的 `kontinue-landing` 仓库提供中英文主页、交互式 Ilograph HTML 导出和沙箱实验环境的 Node.js 服务。在该仓库运行 `npm start` 可查看架构图，也可将实验环境连接到运行中的集群。

## 仓库目录

| 路径 | 用途 |
| --- | --- |
| `cmd/kontinue-apiserver` | 沙箱生命周期 API 服务 |
| `cmd/kontinue-gateway` | HTTP 与 WebSocket 网关 |
| `cmd/kontinued` | 管理本机槽位与恢复操作的节点守护进程 |
| `cmd/kontinue-cri-shim` | CRI 请求代理与检查点拦截 |
| `cmd/ktctl` | 查询链路、管理沙箱和模板、查看仪表盘、处理签名文件的 CLI |
| `internal/apiserver` | 生命周期、调度、检查点、恢复、鉴权和 webhook |
| `internal/gateway` | 路由准入、流量转发和并发唤醒合并 |
| `internal/node` | 数据装载、Arena 恢复、gVisor 驱动、故障恢复与节点归属 |
| `internal/store` | PostgreSQL、Redis 接口及测试用内存存储 |
| `pkg/protocol` | Go 和 Rust 共用的版本化 JSON、HTTP、gRPC 与生命周期协议 |
| `pkg/telemetry` | OpenTelemetry 配置、W3C 上下文传播、Flight Recorder 和链路查询 |
| `crates/ktd` | 客体 PID 1、文件、PTY、命令执行与 HeldInit |
| `crates/kontinue-runsc` | gVisor OCI 运行时的 Rust 包装器 |
| `crates/kontinue-arena` | 处理快照分块的 Rust 工具 |
| `sdk/python` | Python SDK 与 PTY 测试 |
| `sdk/typescript` | TypeScript SDK 与 PTY 端到端测试 |
| `deploy` | Kubernetes 权限、Helm chart 和 Kind 开发环境清单 |
| `hack` | Kind 安装、部署、端到端测试、基准与恢复脚本 |

## 安装到 Kubernetes

使用外部 PostgreSQL、Redis 和 S3 兼容存储时，先准备工作节点、受信 CA 证书和访问凭据，再安装 Helm chart。[安装指南](deploy/production/README.md)

## 本地 Kind 集群

本地开发需要 Docker、kind、kubectl、Helm 或 Cilium CLI、Go、Rust 和 Python。工作节点还要能够挂载 `/dev/fuse`。

```bash
make kind-up
```

`make kind-up` 创建 `kontinue-dev` 集群，安装 Cilium，构建并导入镜像，再应用 `deploy/` 中的清单。Kind 把 API Server 映射到 `127.0.0.1:18081`，把 Gateway 映射到 `127.0.0.1:18080`。

集群就绪后，读取本地开发租户的凭据，再运行双沙箱示例。脚本结束时会删除本次创建的沙箱和模板。

```bash
export KONTINUE_TENANT_TOKEN="$(kubectl --context kind-kontinue-dev -n kontinue-system get secret kontinue-api-credentials -o json | python3 -c 'import base64,json,sys; v=json.loads(base64.b64decode(json.load(sys.stdin)["data"]["tenants.json"]))["local"]; print(v[0] if isinstance(v, list) else v)')"
python3 examples/demo_memory_template.py
```

要验证带认证的文件操作、应用端口、运行中分叉和自动恢复，可运行 `make kind-e2e` 或 `python3 examples/demo_lifecycle.py`。

要查询链路，把集群 Secret 中的运维凭据设为 `KONTINUE_TRACE_TOKEN`，并让项目主页连接转发后的 API 和链路查询端点。使用完本地集群后，可运行以下命令清理。

```bash
make kind-down
```

### 工作节点维护

用 `kubectl cordon <node>` 停止向节点分配新沙箱和创建新 Carrier Pod。已有客体可以继续提供服务和创建检查点。请求重试时，先前已分配的生命周期操作仍在原节点完成。要迁移客体，先挂起，再在兼容且可调度的节点上恢复。维护完成后运行 `kubectl uncordon <node>`。

调度器读取 Kubernetes Node 对象，检查 Ready 状态、删除时间戳和污点。随项目提供的 Carrier 容忍 `dedicated=kontinue-sandbox:NoSchedule`。所有工作节点都不可用时，API 返回 HTTP 503，协调器稍后重试待创建的沙箱。

### Carrier 出站网络策略

Kubernetes 清单在工作节点挂载 `kontinue-carrier-egress` ConfigMap，默认拒绝新建出站连接。部署前可编辑其中的 `policy.json`。要更换 ConfigMap，需把它挂为目录，并在每个节点配置 `KONTINUE_EGRESS_POLICY_FILE` 或 `--egress-policy-file`。规则按目标网段、协议和端口匹配，下面的示例允许对一个地址发起 HTTPS 连接。

```json
{
  "deny": ["169.254.0.0/16"],
  "allow": [{"cidr": "192.0.2.10/32", "protocol": "tcp", "ports": [443]}]
}
```

显式拒绝规则优先。部署同时使用 IPv4 和 IPv6 时，两种地址都要配置。需要 DNS 的服务要显式放行 DNS。沙箱仍可使用回环、回复已建立的入站连接，以及执行 IPv6 邻居发现。冷启动、创建模板、分叉和恢复时，系统在启动客体前安装当前规则。运行中的沙箱沿用原规则。要应用改动，等待 kubelet 将 ConfigMap 更新投射到每个工作节点，再挂起并恢复沙箱。投射内容无效时，节点就绪检查失败，修复前停止接收新任务。

同一文件中的 `tenants` 对象可进一步限制租户访问，键名与 API 凭据中的租户名一致。例如，在上面的策略中加入 `"tenants":{"offline":{"allow":[]}}`，会阻止 `offline` 租户建立出站 HTTPS 连接。对已配置的租户，目标须同时得到租户规则和顶层规则许可。未列出的租户沿用顶层规则。网关唤醒沙箱、协调器重试模板构建时，API 也会使用沙箱或模板记录的所有者来选择规则。

对单个沙箱限制出站流量，可在经过认证的 `POST /v1/sandboxes` 请求中，与其他创建参数一起传入 `egressPolicy`。以下请求允许客体向一个地址建立 HTTPS 连接，前提是集群和租户规则也都放行。

```json
{
  "baseImage": "ghcr.io/lingdie/kontinue/python-agent:dev",
  "egressPolicy": {
    "allow": [{"cidr": "192.0.2.10/32", "protocol": "tcp", "ports": [443]}]
  }
}
```

分叉默认继承源沙箱的策略。在 `POST /v1/sandboxes/{id}/fork` 中设置 `children[].egressPolicy`，可以进一步收紧指定子沙箱的策略。显式快照保存源策略、执行代次和 Carrier 层级。源沙箱及其模板删除后，仍可按快照 ID 恢复。旧快照优先沿用原模板的层级，找不到时采用请求指定的层级或系统默认值。恢复请求省略策略时继承原策略，提供更宽的策略时取交集，`{"allow":[]}` 会阻止所有新建出站连接。沙箱和快照的响应都包含已保存的沙箱级规则。每份策略（含计算出的交集）允许的 allow 与 deny 条目合计最多 256 条，每条 allow 最多 64 个端口。

Go、Python 和 TypeScript SDK 均可在创建或分叉时传入策略。所有节点都缺少沙箱级策略支持时，受限请求返回 HTTP 503，并保留原 ID，等待可执行策略的节点。即使设置 `--require-egress-policy=false`，带沙箱级限制的请求仍须满足这个条件。

设置 `KONTINUE_TENANT_TOKEN` 后，可运行 `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` 验证整个生命周期。演练在单独的沙箱中启动回显服务，集群和租户策略需要放行到 Carrier 地址的 23841 和 23842 端口上的 TCP 和 UDP。在专用双节点集群中可加上 `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"`，临时封锁源节点的调度，在另一节点验证恢复结果。

API 默认启用 `--require-egress-policy=true`。它选择已声明支持 Carrier 出站策略的节点，并以资源所有者身份请求受策略保护的激活。所有节点都不满足条件时，新建沙箱或模板返回 HTTP 503。合适的节点注册后，处理流程沿用原 ID 继续。工作节点和 API 副本应使用同一发行版本。较早启动的沙箱可以通过挂起后恢复来应用策略。本地开发若需放开访问，可在 API 设置 `--require-egress-policy=false`，并省略节点策略文件。

独立 gVisor 驱动使用 host 网络模式，网络范围限定在 Carrier Pod 自己的网络命名空间内。启用 `KONTINUE_HOST_NSENTER=true` 时，节点守护进程需要访问宿主的 PID 命名空间，并使用带 nf_tables 和 conntrack 的 Linux 5.6 或更高版本。节点镜像提供 `ip`、`nft` 和 `nsenter`。守护进程核实 CRI 分配和 Pod IP 后，在启动期间固定使用该网络命名空间，支持 CNI 命名空间名称和 CRI 报告的沙箱 PID。上报出站策略能力前及之后的定期检查中，节点会在临时网络命名空间内安装测试过滤器。检查失败后，节点撤销就绪状态并停止接收受保护的沙箱，直到检查通过。可在装有 iproute2、util-linux、nftables 并具备 CAP_SYS_ADMIN、CAP_NET_ADMIN 的 Linux 主机上运行 `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` 验证过滤器。

### 租户认证与令牌轮换

通过 `--tenant-keys-file` 或 `KONTINUE_TENANT_KEYS_FILE`，让 API 读取挂载的 Secret 目录中的 `tenants.json`。每个租户可映射到一个 bearer token 或一组可接受的 token。轮换时先同时发布新旧令牌，确认每个 API 副本都接受新令牌，再切换客户端并移除旧令牌。每次完整提交文件，副本会跟随 kubelet 投射后的原子替换更新。文件缺失或无效时，API 拒绝租户请求，就绪检查失败，直至修复。本地开发如需明确关闭租户认证，可使用 `--allow-unauthenticated-tenants`。

### 运维人员查询链路

API、网关和工作节点通过 `GET /debug/traces` 提供运维链路查询。可设置专用 `KONTINUE_TRACE_TOKEN`，或用 `KONTINUE_TRACE_TOKENS_FILE` 指向挂载的 Secret 目录中的 JSON bearer token 数组，后者优先。未配置凭据时，端点返回 HTTP 404。令牌文件无效时，链路请求返回 503。运行时辅助进程通过节点本地的 Unix socket 上报 span。

轮换时同时发布新旧令牌，在每个服务实例上验证读取，切换链路查询客户端，然后移除旧令牌。在运行 `ktctl trace` 的机器上设置 `KONTINUE_TRACE_TOKEN`。运维访问可走 Kubernetes 端口转发或 HTTPS Ingress。

### 文件签名 URL 的密钥轮换

所有 API 副本须使用同一组签名密钥。设置 `KONTINUE_FILE_URL_KEYS_FILE` 指向挂载的 Secret 目录中的 JSON 字符串数组。第一把密钥为新 URL 签名，所有密钥都可用于验证上传与下载。文件缺失或无效时，签名文件传输、链接创建和就绪检查都会返回 HTTP 503。使用单个静态密钥时也可设置 `KONTINUE_FILE_URL_SECRET`。

为使已有链接在轮换中继续有效，先把当前密钥放在首位，以真实密钥发布 `["old", "new"]`。确认每个副本已收到更新，再发布 `["new", "old"]`。最后一个副本切换签名密钥后等待一小时，让旧链接过期，然后移除旧密钥。如果因密钥泄露而直接移除它，各副本收到更新后会立即拒绝相应签名的链接。

### 工作节点 RPC 身份

API Server、节点守护进程和宿主机 CRI shim 之间的节点 RPC 使用双向 TLS。在每个进程上，将 `NODE_RPC_CA_FILE`、`NODE_RPC_CERT_FILE` 和 `NODE_RPC_KEY_FILE` 指向挂载的 PEM 文件。用专用 RPC CA 签发三类身份，每张证书只包含一个 URI 类型的主题备用名称（SAN）。

| 组件 | URI SAN | 证书用途和权限 |
| --- | --- | --- |
| API Server | `spiffe://kontinue.internal/apiserver` | 客户端认证。管理槽位、准备检查点并读取结果。 |
| 工作节点 | `spiffe://kontinue.internal/worker/<node-name>` | 服务端和客户端认证。提供本节点 RPC，并从对等节点读取清单及分块。 |
| CRI shim | `spiffe://kontinue.internal/cri-shim/<node-name>` | 客户端认证。在本节点执行准备好的 kubelet 检查点操作。 |

节点进程和 shim 都使用 Kubernetes 节点名（`NODE_NAME` 或 `--node-id`）。节点证书还须包含对外 RPC 地址的 IP 或 DNS SAN。本地 shim 使用回环连接时，还需要 `127.0.0.1` 的 IP SAN。每个节点使用各自的工作节点密钥和 shim 密钥。客户端同时检查目标地址与预期节点身份。

服务在每次新握手时重新加载终端实体证书，长连接在五分钟后排空。更换 CA 时，先部署同时信任新旧 CA 的证书包，再更换证书。本地 Kind 清单和 shim 安装脚本为开发环境显式启用了 `--node-rpc-insecure=true`。

### 私有快照存储

在 API Server 和工作节点上设置 `CAS_HTTP_URL`，指向桶或前缀的 HTTPS URL，例如 `https://minio.example.internal/kontinue`。将 `CAS_S3_REGION` 设为桶所在区域，可为检查点、恢复和垃圾回收启用 S3 Signature Version 4。使用内部 CA 时，在 `CAS_CA_FILE` 挂载 PEM 证书包。网关无需访问对象存储桶。

AWS SDK 通过凭据缓存为每次请求获取签名凭据。可使用工作负载身份，或注入 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和临时凭据所需的 `AWS_SESSION_TOKEN`。工作节点需要读取和写入对象，API 需要读取和删除对象。授予限定范围的 `s3:ListBucket`，使不存在的键在存在性检查中返回 404。已有 HTTP 端点也可通过 `CAS_AUTH_TOKEN` 使用 bearer 认证。Kind 开发清单使用允许匿名访问的开发桶。

要轮换桶凭据，将 `CAS_S3_CREDENTIALS_FILE` 指向挂载的 Secret 目录中的文件，并设置 `CAS_S3_REGION`。文件是一个 JSON 对象，包含 `AccessKeyId`、`SecretAccessKey`，可选字段有 `SessionToken` 和 RFC 3339 格式的 `Expiration`。API、工作节点和 `ktctl` 在下一次签名请求时使用投射后的新文件。凭据缺失、无效或已过期时，请求在发送前失败。先发布完整凭据文件，确认副本和客户端均已切换，再撤销旧账户密钥。挂载整个目录，便于 Kubernetes 原子替换文件。

客户端可在 `POST /v1/sandboxes/{id}/snapshots` 中指定 `snapshotId`，以便重试同一次快照。运行中的执行实例重用自己的快照名称时，API 返回首次发布的快照。其他执行实例复用该名称或请求已退役名称时，API 返回 HTTP 409。更换 API 实例后，待完成的捕获会继续执行，发布前暂停受理该沙箱的挂起和分叉。垃圾回收后，PostgreSQL 仍为每次捕获保留一条快照名称占用记录。

从尚未支持快照名称占用的版本升级时，应先排空会生成检查点的请求，让在途捕获结束。待旧 API 副本停止后，再让新版副本向同一桶发布。已有快照记录仍可读取和恢复。

恢复 PostgreSQL 和存储桶后，可运行 `ktctl verify-snapshots`，读取并校验已恢复元数据引用的检查点文件和内存分块。跨集群演练还会验证客体进程内存、卷数据和已有凭据。[灾难恢复流程](./docs/DISASTER_RECOVERY.md)

### 在 Kubernetes 上分叉沙箱

连接中断后重试 `POST /v1/sandboxes/{id}/fork` 时，使用原来的 `Idempotency-Key`，API 会返回原来的分支标识。每次新分叉为匹配的订阅记录一个 `sandbox.forked` 事件，API 恢复后也遵循这个规则。接收方可以按事件 ID 去重。从旧版分叉通知处理逻辑升级时，先完成在途分叉并切换全部 API 副本，再恢复流量。

默认每个新 fork 请求最多创建 64 个子沙箱，可通过 `--max-fork-children` 调整。超限请求在占用名称和捕获父沙箱之前返回 HTTP 422。调低上限后，已受理的操作和携带原幂等键的重试仍可完成。每个 API 副本默认在并发的 fork 请求之间合计最多并行处理 8 个分支，可按工作节点容量设置 `--fork-parallelism`。

### 在 Kubernetes 上共享沙箱卷

在每个工作节点上把共享文件系统挂到同一路径，并确保守护进程可见该挂载，然后通过 API 和网关运行跨节点卷测试。测试覆盖多方并发写、原子重命名、文件与目录同步、数字 UID/GID 和只读保护。[共享卷验证](./docs/SHARED_VOLUMES.md)

### 控制面存储配置

在 API 上设置 `POSTGRES_DSN`，并让 API、网关和工作节点指向同一个 Redis 实例与逻辑库。服务启动时检查依赖。API 的 `/readyz` 检查 PostgreSQL 和 Redis，网关与工作节点检查 Redis。各服务单独通过 `/healthz` 报告进程是否存活。只有允许进程退出后丢失状态的本地开发才适合使用 `--allow-in-memory-stores`，该模式下每个进程各自维护内存数据。

各服务应连接当前可写实例。PostgreSQL 就绪检查会读取恢复模式和事务的只读设置。使用多主机 DSN 时，设置 `target_session_attrs=read-write`，使 pgx 为元数据和咨询锁连接选择可写服务器。故障切换时，先隔离原主库并断开旧客户端连接，再将流量切给已提升的新主库。

Redis 就绪检查通过 Lua 脚本执行 `INFO replication`，读取主从角色与复制历史 ID，并在同一次往返中对保留键 `kt:readiness:writer` 执行条件写入 `SET ... XX`。为访问 Redis 的服务身份授予 `INFO` 以及常规脚本和数据命令权限。探测键应保持不存在，正常探测不会创建它。Redis 主从切换后，新主库必须收到新的工作节点归属报告，才能对外提供路由。若连到只读副本、写入被拒或依赖不可达，受影响的服务返回 HTTP 503。

### Kubernetes 上的 Redis 连接

API Server、网关和工作节点支持 `REDIS_URL`（如 `rediss://redis.example.internal:6379/0`）以及原有的 `REDIS_ADDR=host:port`。显式指定的 `--redis-addr` 优先，其次是 `REDIS_URL`、`REDIS_ADDR`。可通过 `REDIS_USERNAME` 和 `REDIS_PASSWORD` 提供 ACL 凭据，或在 Secret 中提供含凭据的连接 URL。

使用 `rediss://` 启用 TLS。客户端用系统信任库或 `REDIS_CA_FILE` 指定的 PEM 包校验服务端主机名。双向 TLS 还需挂载 `REDIS_CLIENT_CERT_FILE` 和 `REDIS_CLIENT_KEY_FILE`。使用旧式 host:port 端点时，提供 CA 或客户端证书文件也会启用 TLS。轮换文件后需滚动更新服务。

### Kubernetes 检查点请求的 TLS

API Server 向工作节点 IP 发送检查点请求时，默认校验 kubelet 的服务端证书。若集群用专用签发者，需挂载对应的 kubelet CA 包并设置 `KUBELET_CA_FILE` 或 `--kubelet-ca-file`。证书的 SAN 必须包含节点对外公布的 IP。未显式指定 CA 文件时，API 在集群内使用挂载的服务账户 CA，在集群外使用系统信任库。每个请求都会重新读取服务账户 token，以支持投射令牌轮换。

API 服务账户可以在 `kontinue-sandboxes` 命名空间内读取、创建和删除 Carrier Pod，读取单个 Node，并对 `nodes/checkpoint` 执行 create。更改 `--carrier-namespace` 时，须在目标命名空间安装 Carrier 的 Role 和 RoleBinding。仓库附带的权限已在启用 kubelet webhook 鉴权的 Kubernetes v1.37 上验证。采用其他发行版或版本时要核对 kubelet 鉴权映射。某些旧映射通过 `nodes/proxy` 授权检查点操作，这也会授权访问其他 kubelet 端点，是否授予需由运维人员决定。

本地 Kind 使用自签名 kubelet 证书，部署清单显式启用 `--kubelet-insecure-tls=true`。生产环境应使用前述证书校验配置。

## API 示例

从就绪的模板创建沙箱。以下示例假设 API 可通过本机的 8081 端口访问，`tpl-python` 需换成实际的模板 ID。使用上面的 Kind 默认端口映射时，将 API 端口换为 18081，Gateway 端口换为 18080。

```bash
curl -X POST http://127.0.0.1:8081/v1/sandboxes \
  -H "Authorization: Bearer $KONTINUE_TENANT_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-create-001" \
  -d '{
    "templateId": "tpl-python",
    "idleTimeoutSeconds": 900,
    "metadata": {"source": "readme"}
  }'
```

查看当前租户的仪表盘。

```bash
curl http://127.0.0.1:8081/v1/dashboard \
  -H "Authorization: Bearer $KONTINUE_TENANT_TOKEN"
```

从创建响应的 `X-Trace-ID` 获取链路 ID，设置 `TRACE_ID` 后查询对应链路。

```bash
curl "http://127.0.0.1:8081/debug/traces?trace_id=$TRACE_ID" \
  -H "Authorization: Bearer $KONTINUE_TRACE_TOKEN"
```

也可以在命令行用 `ktctl trace` 聚合多个端点的结果。

```bash
go run ./cmd/ktctl trace \
  --endpoints http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082 \
  --trace-id "$TRACE_ID"
```

## SDK

SDK 提供与 E2B 风格兼容的沙箱接口。示例需要已就绪的模板、API 与 Gateway 地址以及租户令牌。Python 客户端可从 `KONTINUE_TENANT_TOKEN` 环境变量读取凭据。[SDK 配置](sdk/README.md#configuration)

### Python

```python
from kontinue import Client, Sandbox

client = Client(
    base_url="http://127.0.0.1:8081",
    gateway_url="http://127.0.0.1:8080",
)
sandbox = Sandbox.create("tpl-python", client=client)
result = sandbox.commands.run("python -c 'print(42)'")
print(result.stdout)
sandbox.kill()
```

### TypeScript

```ts
import { Sandbox } from "./sdk/typescript/index.ts";

const sandbox = await Sandbox.create({
  template: "tpl-python",
  clientOptions: {
    apiUrl: "http://127.0.0.1:8081",
    gatewayUrl: "http://127.0.0.1:8080",
    apiKey: process.env.KONTINUE_TENANT_TOKEN,
  },
});

const result = await sandbox.commands.run("python -c 'print(42)'");
console.log(result.stdout);
await sandbox.kill();
```

也可以通过 `pkg/sdk` 中的 Go 客户端直接调用 REST 资源接口。

## 基准测试

可以在本地或 GitHub Actions 上运行生命周期测试，比较从提交创建到首条命令完成的延迟、冷分配、检查点恢复和分叉吞吐量。[测试配置、复现命令和参考数据](benchmark/README.md)

## 构建与测试

```bash
make build
make test
```

Go 测试启用 CGo 以使用竞态检测器，发布二进制使用 `CGO_ENABLED=0` 构建。Rust 测试覆盖整个 workspace。仅适用于 Linux 的实现位于 `*_linux.go` 或使用 `#[cfg(target_os = "linux")]` 标记，并为 macOS 提供兼容的桩实现。

为 Linux 交叉编译 Go 二进制。

```bash
make build-linux-go
```

里程碑验收包括 Rust workspace 测试、`go test -race ./...`，以及面向 Linux arm64 和 amd64 的交叉编译。[开发规范](docs/DEVELOPMENT_STANDARDS.zh.md)

## 当前支持范围

已实现模板构建、从内存快照克隆、命令执行、文件操作、WebSocket PTY、挂起、恢复、分叉，以及通过 MinIO 的跨节点恢复。每个请求指定的 CPU 和内存限制作用于宿主机 cgroup。用户进程以 UID 1000 运行，无法通过用户命名空间获得 root 权限。

工作节点执行集群、租户和沙箱三级出站白名单。冷启动仍在优化中。[开发进展](docs/PLAN.zh.md) · [架构设计](docs/ARCHITECTURE.zh.md) · [从模板到沙箱](docs/TEMPLATE_TO_SANDBOX.zh.md) · [开发规范](docs/DEVELOPMENT_STANDARDS.zh.md)
