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

API Server 管理沙箱生命周期，Gateway 转发应用流量。暂停后再恢复，沙箱 ID 保持不变，承载它的节点、Carrier Pod 和 IP 都可以变化。

```mermaid
flowchart TB
    client[Agent / SDK]
    client -->|创建、暂停、恢复、分叉| api[API Server]
    client -->|命令、文件、HTTP、WebSocket| gw[Gateway]
    api --> pg[(PostgreSQL)]
    api --> redis[(Redis)]
    gw -->|查询路由| redis
    api -->|激活沙箱| node
    gw -->|转发到 Pod IP| active
    subgraph worker[Linux 工作节点]
        node[kontinued]
        pool[空闲 Carrier Pod 池]
        active[运行 gVisor 沙箱的 Carrier Pod]
        node -->|调用 runsc 恢复进程| active
        pool -.->|分配一个 Pod| active
        node --> arena[Arena 快照缓存]
    end
    arena <--> store[(S3 兼容对象存储)]
```

**构建模板。** [模板构建器](internal/apiserver/template.go)执行初始化脚本，等应用就绪后请求 kubelet 创建检查点。Kontinue CRI shim 将请求转交给节点服务，由 gVisor 保存进程状态。多个节点可以缓存同一份快照，反复用它创建沙箱。

**创建沙箱。** API Server 将沙箱记录写入 PostgreSQL，[选择兼容节点](internal/apiserver/placement.go)，通过 Redis 预留一个 Carrier。没有合适的空闲 Carrier 时，可能需要等待 Kubernetes 创建 Pod。快照由 [Arena](internal/node/arena/manager.go) 单独管理，可以从本机内存、本机磁盘、其他节点或对象存储读取。因此，即使命中 Carrier 池，也可能需要通过网络读取快照。

**恢复进程并接入流量。** [节点服务](internal/node/hydrator/service.go)调用 gVisor 恢复沙箱。沙箱内的代理 `ktd` 设置实例身份和凭据，再让进程继续执行。激活成功后，API Server 将路由发布到 Redis。[Gateway](internal/gateway/proxy.go) 查询路由，直接向沙箱转发请求。如果沙箱已暂停，Gateway 会先请求 API Server 恢复沙箱。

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
