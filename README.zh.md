# Kontinue

[English](README.md) · 简体中文 · [架构概览](#架构概览) · [本地体验](#本地-kind-集群) · [部署到 Kubernetes](deploy/production/README.md) · [SDK](sdk/README.md) · [性能测试](#性能测试) · [文档仓库](https://github.com/lingdie/kontinue-website)

**Kontinue 是运行在 Kubernetes 上的有状态 AI Agent 沙箱，无需 KVM。** Agent 等待用户输入时，可以暂停沙箱，之后从原来的进程和内存状态继续执行。需要并行尝试多种方案时，也可以从当前状态分叉出多个沙箱。

Kontinue 默认使用 gVisor 的 `systrap` 平台。在没有 `/dev/kvm`、不支持嵌套虚拟化的云主机上也可以部署，需要有配置 Linux 工作节点的权限。

Kontinue 在每个节点维护一个 **Carrier Pod 热池**。池里的通用 Pod 已完成调度和网络配置，有自己的 Pod IP。应用的进程状态另存为内存模板。默认配置下，从模板创建沙箱时才分配 Carrier，并执行 `runsc restore` 恢复应用进程。

在[双节点 Kind 测试](#性能测试)中，并发为 16 时，所有请求均命中 Carrier 池和本地模板缓存。从发起创建到首条命令成功返回，Carrier 池补齐后立即发起请求的 **P95 为 163 ms**，额外等待 690 ms 后发起请求的 **P95 为 200 ms**。两组计时都包含进程恢复。

## 什么时候需要保留进程状态

- **暂停后继续执行。** 沙箱里已经跑起来的服务或解释器可以随沙箱一起暂停，释放运行槽位。下次请求到达 Gateway 时，Kontinue 可以在兼容节点上唤醒沙箱，进程仍能读到暂停前的内存数据。
- **从同一步并行尝试。** Agent 建好索引或算出中间结果后，可以从当前沙箱分叉出多个子沙箱。每个分支独立修改自己的进程内存。如果挂载了同一个可写卷，各分支仍能看到对该卷的修改。
- **复用初始化结果。** 启动应用，等它就绪后保存为内存模板。以后从模板创建沙箱时，应用已经在运行，加载到内存的数据可以直接使用。

通过 [Python、TypeScript SDK](sdk/README.md) 或 [Go 客户端](pkg/sdk) 可以执行命令、读写文件。Gateway 还提供应用端口访问和交互式终端。[完整示例](examples/demo_lifecycle.py)演示了如何分叉沙箱，以及如何用一次 HTTP 请求唤醒暂停的服务。

## 架构概览

客户端始终用沙箱 ID 访问同一个会话。即使暂停后换了一台工作节点，Pod 和 IP 都变了，客户端也可以继续使用原来的 ID。这里有两个入口。**API Server** 负责创建、调度、暂停和恢复沙箱，记录每次执行的状态。**Gateway** 根据当前路由，把命令、文件操作和应用请求发到正在运行的实例。

[![Kontinue 运行时拓扑，展示客户端、控制面、Kubernetes、工作节点、沙箱运行时与存储之间的依赖关系](docs/images/runtime-topology.zh.png)](docs/images/runtime-topology.zh.png)

### 如何把运行中的应用做成模板

以[本地示例里的 HTTP 服务](examples/demo_memory_template.py)为例。服务启动时会在内存里建好一份搜索索引，并把计数器设为零。我们希望每个新沙箱都能直接查询这份索引，同时独立计数。

调用 `POST /v1/templates` 后，[模板构建器](internal/apiserver/template.go)从基础镜像启动一个临时沙箱，执行用户提供的初始化脚本。应用何时就绪由脚本决定。示例脚本会探测 HTTP 接口，只有在限定时间内收到成功响应才会继续。脚本执行完毕后，API Server 请求 kubelet 创建检查点。Kontinue CRI shim 将请求转交给工作节点上的守护进程 `kontinued`，由它调用 gVisor 保存进程状态。

检查点包含进程树和进程内存。Arena 将内存按 2 MiB 分块，跳过全零块，按内容哈希存储其余数据块，并用清单记录如何还原快照。相同的数据块可以复用，其他节点缺少的数据可以从共享对象存储读取。模板就绪后，构建它的临时沙箱就可以释放。

### 创建一个沙箱，时间花在哪里

收到 `POST /v1/sandboxes` 请求后，API Server 将新沙箱记录写入 PostgreSQL，并[选择兼容的工作节点](internal/apiserver/placement.go)。启动延迟既取决于节点上有没有空闲的 Carrier，也取决于快照数据离节点有多远。

**节点上有没有可用的 Carrier Pod？** Kontinue 通过 Kubernetes API 在后台维护一批通用 Carrier Pod。每个空闲 Carrier 都已经有自己的 Pod IP 和网络命名空间。API Server 通过 Redis 预留其中一个。命中 Carrier 池就省去了创建 Pod 和配置网络的等待时间。如果没有合适的空闲 Carrier，请求可能需要等待新 Pod 就绪。

**节点从哪里读取快照？** 即使分配到了空闲 Carrier，节点也可能需要跨网络读取快照。[Arena](internal/node/arena/manager.go) 根据数据所在的位置，为 gVisor 准备恢复所需的文件。

| 数据位置 | 节点如何恢复 |
| --- | --- |
| L1 · 本机内存 | 快照文件已驻留在 tmpfs 中。节点通过硬链接为本次恢复建立独立目录，多个沙箱可以读取同一份初始文件。 |
| L2 · 本机磁盘 | 所需数据块都在本地内容寻址存储（CAS）中。节点按清单将它们还原成快照文件。 |
| L3 · 其他节点或对象存储 | 节点从远端补齐缺失的数据。使用 ArenaFS 时，gVisor 可以在全部内存页到齐前开始恢复。应用稍后访问尚未加载的页面时，仍可能等待网络读取。 |

默认配置下，[节点守护进程](internal/node/hydrator/service.go)在 Carrier 的网络命名空间中通过 `runsc restore` 恢复沙箱。沙箱内的 [`ktd`](crates/ktd) 是 PID 1，负责设置新实例的身份、凭据和环境变量，再让应用继续执行。此时两个沙箱都能查询构建模板时的索引，修改各自的计数器也互不影响。

下文的[首条命令测试](#性能测试)同时命中了 Carrier 池和 L1 缓存。计时仍然包含节点选址、进程恢复、实例激活，以及首条命令的请求和响应。

### 请求如何到达沙箱

节点确认激活成功后，API Server 将 PostgreSQL 中的沙箱状态更新为 `RUNNING`，再向 Redis 发布路由。[Gateway](internal/gateway/proxy.go) 根据沙箱 ID 查到当前 Pod IP，校验访问令牌后直接转发请求。执行命令、读写文件和交互式终端由 `ktd` 处理，发往应用端口的请求则交给监听该端口的服务。正常访问应用时，流量无需经过 API Server。

### 暂停、恢复和分叉分别保留什么

- **暂停。** Kontinue 先停止向当前实例分配新流量，保存进程状态，记录会话快照后再释放节点上的运行槽位。假设计数器已经变成 7，这次快照保存的就是 7。原始模板里的计数器仍然是 0。
- **恢复。** 客户端可以显式请求恢复，也可以通过 Gateway 的下一次访问触发唤醒。Kontinue 在兼容节点上恢复会话快照，保留沙箱 ID，并为本次运行分配新的执行 ID，防止旧实例迟到的路由更新覆盖当前路由。再次读取计数器，值仍然是 7。
- **[分叉](internal/apiserver/fork.go)。** 如果父沙箱正在运行，Kontinue 只需捕获一次当前状态。如果已经暂停，可以复用会话快照。每个子沙箱都有独立的 ID、凭据和进程内存。两个分支都从 7 开始，之后各自计数。挂载同一个[共享卷](docs/SHARED_VOLUMES.md)的分支仍会看到彼此写入的文件，需要独立修改文件时应使用不同的工作区。

[详细架构](docs/ARCHITECTURE.zh.md) · [从模板到沙箱](docs/TEMPLATE_TO_SANDBOX.zh.md) · [Ilograph 架构图源文件](ilograph.zh.yaml)

## 本地 Kind 集群

[内存模板示例](examples/demo_memory_template.py)会启动一个 HTTP 服务。服务启动时在内存中构建索引、生成随机标记，并把计数器设为零。脚本将运行中的服务保存为模板，再从同一份模板创建两个沙箱。

在仓库根目录执行以下命令。需要 Docker、Kind、kubectl、Helm 或 Cilium CLI、Make、Go、Rust 和 Python 3。Docker 宿主机需要提供 `/dev/fuse`。请使用可以删除的开发集群。[部署脚本](hack/deploy-kind.sh)会切换 kubectl 上下文，安装 Cilium 时可能重建已有的 `kontinue-dev` 集群。

```bash
make kind-up

export KONTINUE_API_URL=http://127.0.0.1:18081
export KONTINUE_GATEWAY_URL=http://127.0.0.1:18080
export KONTINUE_TENANT_TOKEN="$(
  kubectl --context kind-kontinue-dev -n kontinue-system \
    get secret kontinue-api-credentials -o json |
  python3 -c 'import base64, json, sys
data = json.load(sys.stdin)["data"]
token = json.loads(base64.b64decode(data["tenants.json"]))["local"]
print(token[0] if isinstance(token, list) else token)'
)"
python3 examples/demo_memory_template.py
```

下面是一次实际运行的输出。每次构建模板时，随机标记都会变化。

```text
Clone  Request      Bake marker       Hits  Index lookup
A      GET  /state  ab205db07958a538     0  42
B      GET  /state  ab205db07958a538     0  42
A      POST /inc    ab205db07958a538     1  42
B      GET  /state  ab205db07958a538     0  42
```

两个沙箱继承了相同的标记和索引。给 A 的计数器加一后，B 仍然是零。脚本会校验这些值，确认两个沙箱的 ID 和访问令牌各不相同，最后删除示例创建的沙箱和模板。需要删除开发集群时，运行 `make kind-down`。

## 性能测试

两项测试都从 **SDK 发起创建请求前**开始计时。首条命令测到 Gateway 返回正确的 `echo ready` 输出。首个 HTTP 响应测到模板中已启动的服务通过 Gateway 返回 HTTP 200，且响应体为 `pong`。

| 测量场景 | 并发 | 成功数 | P50（ms） | P95（ms） | P99（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 首条命令，Carrier 池补齐后立即发起 | 16 | 320/320 | 131.12 | 163.17 | 169.48 |
| 首条命令，Carrier 池补齐后再等 690 ms | 16 | 320/320 | 166.67 | 199.69 | 205.56 |
| 首个 HTTP 响应，在 Kontinue 上运行 OpenSandbox M1 负载 | 10 | 600/600 | 131.10 | 168.98 | 205.39 |

2026 年 12 月 5 日测试时，两个 Kind 工作节点共享一台 12 vCPU、11.7 GiB 内存的 Linux arm64 虚拟机。服务基于 [339e1dc](https://github.com/lingdie/kontinue/commit/339e1dc71aa85f4b74a16fc6f1750b49c4513e9b) 构建，使用官方发布版 gVisor、Kind 默认网络和本地端口转发。所有请求均使用空闲 Carrier Pod。

首条命令测试的每一波都等到两个节点各有 20 个空闲 Carrier，且两份模板快照都已缓存在各节点的 L1 内存中。640 次创建全部在请求到达后执行了 `runsc restore`，没有预先恢复好的应用实例等待分配。

首条命令的两组测试各执行 20 波。HTTP 数据合并了三轮请求，每轮 200 次。预热和波次之间的等待时间不计入延迟。这组结果适用于单机且 Carrier 充足的场景。Carrier 池耗尽、远端读取快照和持续负载下的表现需要单独测量。

[逐请求耗时与计算方法](benchmark/README.md#december-2026-startup-latency) · [首条命令测试报告](benchmark/handoff/kind-20261205.zh.md) · [复测 HTTP](benchmark/README.md#opensandbox-m1-workload)

## 部署到自己的集群

需要 Linux 工作节点的管理权限，以便配置 containerd、Kontinue CRI shim、kubelet 检查点和特权节点服务。[Helm 安装指南](deploy/production/README.md)列出了 PostgreSQL、Redis、S3 兼容快照存储和共享文件系统的配置要求。

跨节点恢复要求两端的 CPU 架构、CPU 特征和 `runsc` 版本兼容。在一次[双节点 NFS 升级测试](docs/SHARED_VOLUMES.md#mount-loss-and-worker-upgrade-verification)中，进程在另一节点恢复后保留了原来的 PID 和内存，也能读到同一工作区的文件。共享卷数据需要单独备份。

- [运维指南](docs/OPERATIONS.zh.md)介绍节点维护、出站网络策略、凭据轮换和快照存储。
- [节点恢复](docs/NODE_RECOVERY.zh.md)和[灾难恢复](docs/DISASTER_RECOVERY.md)记录了故障场景与恢复演练。
- [开发指南](docs/DEVELOPMENT_STANDARDS.zh.md)介绍构建和测试流程。可从 `make build` 和 `make test` 开始。
