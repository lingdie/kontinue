# Kontinue 架构设计、组件职责与 MVP 规划

> 英文原版见 [ARCHITECTURE.md](./ARCHITECTURE.md)。
>
> **名称：** Kontinue（Kubernetes + Continue）。冻结客体进程并从捕获的内存镜像中恢复其进程树。
> **定位：** 面向 Agent 工作负载（代码沙箱、浏览器操控、强化学习 rollout 及交互式分析）的高吞吐内存快照与恢复平台。
> **技术栈：** 控制面采用 PostgreSQL 与 Redis；依托预热 Carrier Pod 池与 Kubernetes Kubelet Checkpoint API；底层采用 gVisor（`runsc`）配合三级内存 Arena（tmpfs、NVMe CAS、ArenaFS FUSE 及 P2P）与 OpenTelemetry 链路追踪。
> **相关文档：** 任务账本见 [PLAN.zh.md](./PLAN.zh.md)；开发与语言规范见 [DEVELOPMENT_STANDARDS.zh.md](./DEVELOPMENT_STANDARDS.zh.md)；1 对 N 克隆路径见 [TEMPLATE_TO_SANDBOX.zh.md](./TEMPLATE_TO_SANDBOX.zh.md)。GPU `cuda-checkpoint` 仍处于延后状态；截至 M4 的产品形态为纯 CPU 与内存沙箱。

---

## 1. 核心组件

全系统包含六个运行时进程与一个诊断 CLI，每个组件职责单一。

| 名称 | 二进制文件 | 部署形态 | 职责 |
| :--- | :--- | :--- | :--- |
| **Kontinue API Server** | `kontinue-apiserver` | 无状态 Deployment | 负责模板管理、沙箱启停与分叉、Best-of-K 调度放置、调用 Kubelet `/checkpoint` 以及后台补充 Carrier 池 |
| **Kontinue 网关** | `kontinue-gateway` | 无状态 Deployment | 面向基于主机名路由与 SDK 的边缘代理；跟踪活跃请求连接并对已挂起沙箱执行 `singleflight` 自动唤醒 |
| **Kontinue 节点守护进程** | `kontinued` | 每个沙箱工作节点一个 DaemonSet Pod | 负责槽位热替换、三级 Arena 视图管理与跨节点 P2P 传输 |
| **Kontinue CRI Shim** | `kontinue-cri-shim` | 宿主机 systemd 守护进程 | 位于 Kubelet 与 `containerd.sock` 之间的轻量级 CRI 代理；可在 `kontinued` 重启期间存活并拦截检查点调用 |
| **Kontinue gVisor 包装器** | `kontinue-runsc` | 宿主机二进制，`RuntimeClass: kontinue-gvisor` | OCI 包装器；负责注入 overlay、网络配置与后台恢复参数，并在 `wait --restore` 返回时上报结果 |
| **Kontinue 客体代理** | `ktd` | 沙箱内部 PID 1，监听 49983 端口 | 负责进程冻结、挂起初始化（held init）、命令执行（exec）、PTY 与文件操作，对应 E2B 中的 `envd` |
| **Kontinue CLI** | `ktctl` | 运维操作命令行工具 | 提供模板管理、沙箱调试以及 `ktctl trace <sandbox-id>` |

---

## 2. 架构选型原因

E2B 可将运行中的环境烘焙进内存并在百毫秒级完成恢复，而在 Kubernetes 上直接实现这一点会遭遇四重约束：

1. **etcd 在热路径上过于缓慢。** 传统 CRD Operator 在一次挂起和恢复过程中需要读写 etcd 6–10 次，还需等待 watch、reconcile、调度器、Kubelet PLEG 与 CNI，耗时达 1–3 秒，且 Kubernetes API Server 在 100–200 QPS 左右即触发限流。Kontinue 将沙箱状态保存在 PostgreSQL 与 Redis 中，Kubernetes 仅在后台维护 Carrier Pod 池。热创建或热恢复既不写 etcd，也不等待调度器与网络配置。
2. **Kubelet 检查点不支持恢复，且 CRI 检查点接口在该运行时上未实现。** Kubernetes v1.30+ 提供了 `POST https://<node>:10250/checkpoint/{namespace}/{pod}/{container}`，但它只导出本地 tar 包且没有恢复 API；containerd 的 CRI `CheckpointContainer` 对沙箱运行时直接返回 `Unimplemented`，且 Kubelet 仅能对已知 Pod 触发检查点。因此每个沙箱都宿主在一个真实的预热 Carrier Pod 内：`kontinue-cri-shim` 将 `CheckpointContainer` 转发给 `kontinued` 导出拆分式 gVisor 快照；恢复时挂载本地或按需加载的内存视图并调用 `runsc restore`，无需拉取镜像或解压完整 tar 包。
3. **按需分页与增量存储。** gVisor 检查点采用无压缩拆分格式：体积仅数 MB 的 `checkpoint.img`、页索引 `pages_meta.img` 以及原始内存镜像 `pages.img`。`runsc restore --background=true` 在加载完 `checkpoint.img` 后即可立即运行，缺失内存页在后续通过 `pread` 按需读取。借助 L1 tmpfs、L2 2MiB BLAKE3 分片与 L3 ArenaFS（FUSE + P2P），恢复开销极低且可去重约 85–95% 的存储内存页。
4. **隔离性与克隆后的干净身份。** gVisor 提供用户态内核隔离边界，`ktd` 作为客体 PID 1 运行。恢复时，处于挂起等待状态的 `POST /internal/init` 会轮换令牌、注入从未进入模板镜像的租户密钥、重设 PRNG 随机种子，并重置 `machine-id`、主机名与时钟偏移。

---

## 3. 系统拓扑

系统划分为四层：边缘层、控制面、节点数据面与存储层。

```mermaid
flowchart TB
    subgraph clients ["调用方"]
        SDK["Agent SDK / ktctl"]
        Browser["Web 预览 / Webhook"]
    end

    subgraph edgePlane ["边缘层（无状态）"]
        Gateway["kontinue-gateway：HTTP/WS 代理、活跃度跟踪、singleflight 自动唤醒"]
    end

    subgraph controlPlane ["控制面（无状态副本）"]
        API["kontinue-apiserver：生命周期管理、Best-of-K、Carrier 补齐、空闲回收"]
    end

    subgraph stateStores ["状态存储"]
        PG["PostgreSQL：模板、快照、沙箱元数据"]
        RD["Redis：kt:route、空闲槽位、ExecutionID 栅栏、心跳"]
        CAS["S3/MinIO：2MiB BLAKE3 分片与清单"]
    end

    subgraph k8sInfra ["Kubernetes（旁路，不走热路径）"]
        Apiserver["kube-apiserver：后台 Carrier 池"]
        Kubelet["Kubelet HTTPS 10250 检查点接口"]
    end

    subgraph workerNode ["沙箱工作节点"]
        CRIShim["kontinue-cri-shim"]

        subgraph nodeDaemon ["kontinued"]
            SlotMgr["SlotHydrator"]
            Arena["Arena：L1 tmpfs / L2 NVMe / L3 ArenaFS"]
            P2P["Arena P2P gRPC"]
        end

        Runsc["containerd + shim-runsc-v1 + kontinue-runsc"]

        subgraph carrierPod ["预热 Carrier Pod"]
            Ktd["ktd PID 1"]
            Workload["Python / Node / 浏览器 / Agent 进程树"]
        end
    end

    SDK -->|"create / suspend / fork"| API
    SDK -->|"exec / files"| Gateway
    Browser -->|"port-sandboxId.domain"| Gateway

    Gateway -->|"路由查询与活跃状态"| RD
    Gateway -->|"运行中沙箱"| Ktd
    Gateway -.->|"已挂起：singleflight 合并唤醒"| API

    API --> PG
    API --> RD
    API -.-> Apiserver
    API -->|"HydrateSlot / PrepareCheckpoint"| SlotMgr
    API -->|"POST 10250/checkpoint"| Kubelet

    Kubelet --> CRIShim
    CRIShim --> SlotMgr
    CRIShim --> Runsc
    SlotMgr --> CRIShim
    SlotMgr --> Ktd
    Runsc -->|"pread pages.img"| Arena
    Arena --> P2P
    Arena --> CAS
    Ktd --> Workload
```

---

## 4. 各组件职责边界

### 4.1 `kontinue-apiserver`

负责生命周期 API：模板烘焙、沙箱克隆（1 对 N）、挂起、恢复、分叉（1 对 K）与删除。请求可携带 `Idempotency-Key`；每次路由变更均受单调递增 `ExecutionID` 栅栏保护。

通过模板或快照创建沙箱时，API 在同一个 PostgreSQL 事务中读取来源记录、核验卷归属并写入待分配的沙箱。共享快照锁保护选中的快照，直到事务提交。API 按心跳筛选兼容节点，并优先选择快照在本地且有足够空闲内存的节点。有空闲激活名额的 worker 可以领取任务，随后 API 为它预留热 Carrier。每个 worker 默认允许同时激活 8 个沙箱，其中最多 4 个执行原生恢复。两个上限可分别通过 `--activation-concurrency` 和 `--native-restore-concurrency` 调整。等待领取和恢复期间，数据库连接已归还连接池。恢复完成后，API 核对生命周期、执行 ID 和槽位再发布结果。

在冷启动激活时，API 在生命周期锁的保护下持久化执行意图，并启动或复用对应的 Carrier。等待节点就绪期间会先归还 PostgreSQL 连接；工作节点可将 Carrier 预留给预期生命周期，API 在重新获取锁并核验记录后再继续推进。若在等待激活期间收到删除请求，可取消该预留预期或释放尚未使用的预留槽位。

一旦 CRI 确认了 Pod 身份与 CNI 网络，专用 Carrier 即可启动独立的客体实例；该预留归属于单一生命周期。对于已被取消的 Pod，在其占位容器启动且常规检查通过后，工作节点可将其重新纳入共享空闲池。若客体触发原生检查点，工作节点会在 Kubelet 调用 CRI shim 之前，将运行中占位容器的 CRI ID 绑定到该客体上。

执行检查点时，API 先向 `kontinued` 发送 `PrepareCheckpoint`，随后调用 `POST https://<node-ip>:10250/checkpoint/{ns}/{carrier-pod}/sandbox`。待节点确认捕获与上传完成后，API 将快照记录写入 PostgreSQL。PostgreSQL 咨询锁用于串行化同一沙箱上的生命周期操作；每次分叉（fork）都会分配高于其父沙箱客体内存中所保留的执行代数。

挂起流程会原子检查 Redis 中是否存在活跃的网关请求并摘除对应路由；若仍有活跃请求，则路由保持开放，挂起调用方收到 HTTP 409。排空完成后，API 在捕获前先持久化 `SUSPENDING` 状态与目标快照 ID。空闲清扫器（idle sweeper）会重试中断的状态流转、复用已注册的快照，并在节点清理成功后清空记录的槽位。

快照发布方从开始上传直至元数据注册完成，全程持有 PostgreSQL 共享咨询锁。物理垃圾回收（GC）则获取排他锁并重新计算待清理候选集合；若读取任意存活清单失败，当次扫描即行中止。在物理删除全部完成之前，GC 会一直保留候选元数据行。

`CarrierPoolReplenisher` 在后台维持空闲 Carrier Pod 水位。生命周期释放会一直保留旧分配记录，直到 Kubernetes 携带原 Pod UID 确认删除完成，或确认原 Pod 已不存在。API 清扫器还会重试待处理的释放任务，并回收未被引用的快照。

它不代理租户业务流量，也不触碰 `pages.img` 数据字节。

### 4.2 `kontinue-gateway`

接收 `<port>-<sandbox-id>.<domain>` 与 `X-Kontinue-Sandbox-ID` 请求，代理转发 HTTP、WebSocket 及 SDK 调用。

命中处于 `Running` 状态的 `kt:route:{id}` 时，直接转发至 `{pod_ip}:{port}`，热路径完全不经过 API Server。

路由未命中或沙箱处于挂起状态时，请求汇入 `singleflight.Group`：仅由一个调用方触发 `ResumeSandbox`，其余并发请求等待唤醒完成后一并转发。

所有来自外部的 `/internal/*` 请求一律返回 404。网关会对照当前路由原子执行请求准入，并在长连接流期间续约 Redis 准入租约，同时在 `kt:active_at:{id}` 中记录活跃时间。

它不连接 PostgreSQL，不调用 Kubernetes API，也不保留本地持久化状态。

### 4.3 `kontinue-cri-shim`

作为独立的 systemd 服务运行，确保在升级或重启 `kontinued` 时不会断开 Kubelet 与 containerd 之间的连接。

它向 `containerd.sock` 代理 `RuntimeService` 与 `ImageService`，在容器热替换过程中保持 `io.kubernetes.container.hash` 与日志路径一致以防 PLEG 误杀 Pod，并将 `CheckpointContainer` 转发给本地 `kontinued`。

### 4.4 `kontinued`

`SlotHydrator` 复用 Carrier Pod 的沙箱壳、CNI `eth0` 与 Pod IP，使同一套资源池可承载任意基础镜像。独立运行驱动在保持 CRI 占位容器对 Kubelet 可见的同时，挂载 Arena 恢复视图、在 Carrier 网络命名空间中启动独立 `runsc` 实例、调用 `ktd /internal/init` 并发布受栅栏保护的 Redis 路由。

执行检查点时，调用 `ktd /internal/freeze`，运行 `runsc checkpoint --compression=none`，以 2MiB BLAKE3 分片为单位与父快照计算增量差分，仅上传脏页分片，并在 `/var/lib/kubelet/checkpoints/` 下为 Kubelet 写入一个轻量级描述符 tar 包。

Arena 包含三个层级：

- **L1 tmpfs：** 固定的黄金模板。同节点克隆通过硬链接实现，且关闭 `O_DIRECT`。
- **L2 NVMe CAS：** 存储 2MiB 分片与 rootfs 产物，在源节点上实现零网络开销恢复。
- **L3 ArenaFS：** 跨节点恢复首先拉取体积较小的 `checkpoint.img` 与 `pages_meta.img`，将 `pages.img` 暴露为 FUSE 文件。gVisor 的 `AsyncMFLoader` 按需通过 `pread` 读取缺失偏移；`singleflight` 合并对同一 2MiB 分片的并发请求，依次从本地 CAS、源节点 P2P 或对象存储拉取。预取器还会沿 `HotPageIndices` 提前预热即将访问的页。

节点同时提供分片传输 gRPC 服务，并上报 CPUID、`arm64.nopauth`、`runsc` 版本以及 L1/L2 缓存清单。

它不负责集群全局调度，也不与 PostgreSQL 通信。

### 4.5 `kontinue-runsc`

绑定 `RuntimeClass: kontinue-gvisor`。向 Carrier 网络命名空间注入 `--overlay2=root:self` 与 `--network=host`，使恢复后的进程直接持有该 Pod IP；将 `start` 重写为 `runsc restore --image-path=<arena-view> --background=true --direct-io=off`；执行检查点时强制添加 `--compression=none`。

在 worker 上设置 `KONTINUE_TRACE_RESTORE_WAIT=1` 后，启动器会通过后台 `runsc wait --restore` 进程采集 `runsc.wait_restore_complete` span。worker 将恢复视图保留到 `ReleaseSlot`，后续缺页仍可访问 ArenaFS。

### 4.6 `ktd`

`POST /internal/freeze` 校验 `X-Bootstrap-Token`，等待在途 `fork`/`exec` 完成，调用 `sync()`，关闭除控制端口与回环地址之外的已建立 TCP 连接，并设置 `cgroup.freeze=1`。

`POST /internal/init`（支持 `Expect: 100-continue`）校验 `ExecutionID` 栅栏，将模板令牌替换为租户访问令牌，注入环境变量，向 `/dev/urandom` 混入 256 位随机熵，重写 `/etc/machine-id` 与主机名，记录时钟偏移，最后清除 `cgroup.freeze`。

SDK 接口面涵盖 `/v1/process/*`、`/v1/pty` 与 `/v1/files`。同时作为 PID 1 负责回收僵尸进程。

---

## 5. 热路径时序

### 5.1 创建（`CreateSandbox`，不写 etcd）

```mermaid
sequenceDiagram
    autonumber
    participant SDK as Agent SDK
    participant API as kontinue-apiserver
    participant RD as Redis
    participant PG as PostgreSQL
    participant Node as kontinued
    participant Ktd as ktd

    SDK->>API: POST /v1/sandboxes
    API->>PG: 加载黄金快照与硬件指纹
    API->>RD: Best-of-K 选优并 SPOP 空闲 Carrier 槽位
    API->>Node: HydrateSlot
    Node->>Node: 挂载 Arena 视图并替换容器
    Node->>Ktd: POST /internal/init
    Ktd-->>Node: 200 OK
    Node->>RD: Lua 写入 kt:route（executionId=1）
    Node-->>API: 返回 Pod IP
    API->>PG: 提交沙箱 RUNNING 状态
    API-->>SDK: 201 Created
```

### 5.2 挂起与自动唤醒

```mermaid
sequenceDiagram
    autonumber
    participant SDK as Agent SDK
    participant GW as kontinue-gateway
    participant API as kontinue-apiserver
    participant RD as Redis
    participant Kube as Kubelet :10250
    participant Node as kontinued
    participant PG as PostgreSQL

    Note over API,Node: 空闲挂起
    API->>RD: 若无活跃准入请求则排空路由
    API->>PG: 持久化 SUSPENDING 与目标快照 ID
    API->>Node: PrepareCheckpoint
    API->>Kube: POST /checkpoint
    Kube->>Node: 经 CRI shim 调用 CheckpointContainer
    Node->>Node: 冻结、捕获检查点并上传脏 2MiB 分片
    API->>PG: 写入快照行，沙箱置为 SUSPENDED
    API->>Node: 按精确槽位与执行代数执行释放
    API->>PG: 确认释放后清空槽位记录

    Note over SDK,PG: 下一次请求触发单次唤醒
    SDK->>GW: POST /v1/process/exec
    GW->>RD: 路由未命中
    GW->>API: singleflight ResumeSandbox
    API->>Node: 携带 executionId+1 调用 HydrateSlot
    Node-->>API: 返回新 Pod IP
    GW->>Node: 转发等待中的 exec 请求
    Node-->>SDK: 返回结果与 X-Trace-ID
```

---

## 6. 链路追踪

```mermaid
flowchart LR
    Req["客户端"] -->|"traceparent"| GW["gateway"]
    GW --> API["apiserver"]
    API --> Kube["Kubelet 检查点"]
    API --> Node["kontinued"]
    Node --> Peer["源节点 P2P"]
    Node -->|"TRACEPARENT"| Runsc["kontinue-runsc"]
    Node --> Ktd["ktd"]
    GW -.-> Collector["Jaeger / Tempo"]
    API -.-> Collector
    Node -.-> Collector
    Ktd -.-> Collector
    GW -.-> Debug["/debug/traces 或 ktctl trace"]
    API -.-> Debug
    Node -.-> Debug
    Ktd -.-> Debug
```

HTTP 响应返回 `X-Trace-ID`，子进程环境变量携带 `TRACEPARENT`。Span 携带 `sandbox.id`、`snapshot.id`、`execution.id`、`arena.tier`（`L1_TMPFS`、`L2_NVME`、`L3_ARENAFS`）以及 `chunk.source`。支持 OTLP 导出，同时每个进程内部保留定长环形缓冲区。

---

## 7. Kubernetes 边界

- 需使用启用检查点功能的 Kubernetes v1.30+（v1.25–v1.29 需开启对应特性门控）。
- 支持自建集群及 ACK、EKS、TKE、GKE 上的标准节点池。沙箱节点池可使用诸如 `dedicated=kontinue-sandbox:NoSchedule` 的污点。不支持 Fargate、ECI 与 Autopilot；业务节点池保持不变。
- 与 kube-apiserver、调度器、Cilium、Calico、VPC-CNI、CoreDNS、Karpenter 及 Cluster Autoscaler 兼容。
- 沙箱节点的 Kubelet 须将 `--container-runtime-endpoint` 指向 systemd 托管的 `kontinue-cri-shim`。
- 针对每个租户的出向隔离策略计划在 Carrier 网络命名空间上通过宿主机 `nftables` 实现，而不采用依赖标签变更等待 NetworkPolicy 生效的方式。
- 热替换不挂载新的 CSI 卷；rootfs 写入保留在 gVisor overlay 层中，较大的外部文件应存入对象存储或共享文件系统。

---

## 8. 里程碑

```mermaid
flowchart LR
    M0["M0 协议与链路追踪"] --> M1["M1 单节点检查点与 L1 克隆"]
    M1 --> M2["M2 API、网关、挂起与恢复"]
    M2 --> M3["M3 ArenaFS、P2P 与预取"]
    M3 --> M4["M4 冷回退、GC 与 Kind 套件"]
```

### M0

搭建模块布局、`SnapshotManifest`、`ktd` HTTP 协议、节点与 P2P gRPC、支持本地文件与 HTTP Range 的 CAS 存储、`pkg/telemetry` 以及 `ktctl trace`。

完成标准：协议与 Range 测试全部通过，且在 `/debug/traces` 中可看到串联 HTTP、gRPC 与子进程的完整父级 Span。

### M1

实现 `ktd` 冻结、挂起初始化、exec 与文件操作；实现 `kontinue-runsc` 恢复参数重写；实现 CRI shim 与基于 L1 tmpfs 的 `SlotHydrator`；通过 Kubelet 检查点生成无压缩拆分快照。在空闲 Carrier 上执行 `HydrateSlot` 到可执行命令的时间低于 200ms，恢复后的沙箱持有 Carrier IP，旧模板令牌失效，新环境变量生效，且不被 PLEG 驱逐。

### M2

接入 PostgreSQL 与 Redis；实现挂起时的 2MiB 增量差分；完成全套生命周期 API、Best-of-K 放置、池补齐器与空闲清扫器；网关拦截 `/internal/*` 并实现 `singleflight` 唤醒。热路径创建不写 kube-apiserver；20 个并发请求仅唤醒一次已挂起沙箱。

### M3

ArenaFS 先拉取几 MB 的检查点元数据，再以 2MiB 分片按需加载 `pages.img`：优先 P2P，其次对象存储；预取器在后台运行；`wait --restore` 返回时不卸载 FUSE，视图保留至沙箱释放，确保后续缺页读取不丢失。

目标：隔离源节点后，冷节点到首条指令的耗时低于 400ms，未读取页仍可从对象存储加载，且仅在沙箱释放时卸载 FUSE。

### M4

实现冷 Carrier 回退、快照引用计数 GC 以及守护进程重启时的日志化归属权对账。只有当节点持续续约其归属权上报时，网关才对已恢复的执行代放行流量。除非显式请求独立的纯文件系统 gVisor 恢复路径，否则拒绝不兼容硬件。`deploy/` 与 `hack/` 提供完整的 Kind 部署套件。详见 [节点恢复](NODE_RECOVERY.zh.md)。

---

## 9. 仓库目录结构

```text
kontinue/
├── Cargo.toml
├── crates/
│   ├── kt-protocol/        # 共享 JSON 契约、traceparent、FlightRecorder
│   ├── ktd/                # 沙箱内 PID 1
│   ├── kontinue-runsc/     # gVisor OCI 包装器
│   ├── kontinue-arena/     # 2MiB 零页扫描与 BLAKE3 差分计算
│   └── kontinue-carrier/   # Carrier Pod 的 pause PID 1
├── go.mod
├── cmd/
│   ├── kontinue-apiserver/
│   ├── kontinue-gateway/
│   ├── kontinued/
│   ├── kontinue-cri-shim/
│   └── ktctl/
├── internal/
│   ├── apiserver/
│   ├── gateway/
│   ├── crishim/
│   ├── node/
│   └── store/
├── pkg/
│   ├── protocol/
│   ├── storage/
│   └── telemetry/
├── deploy/
├── hack/
└── docs/
```

## 租户凭证与生命周期归属权

Kind 部署会将 `kontinue-api-credentials` 挂载到 API Server 中，其中的 `tenants.json` 保存了租户名到 Bearer 凭证的映射。发起生命周期与模板请求时，需在 `Authorization` 请求头中提供对应租户的 Bearer 凭证。Kind 引导脚本会在首次部署时为 `local` 租户生成随机凭证；修改 Secret 中的租户条目并滚动更新 API Server 即可变更访问权限。`trace-token` 键用于授权访问 API 与网关的管理链路追踪端点。`ktctl` 在发起生命周期请求时读取 `KONTINUE_TENANT_TOKEN`，在采集链路追踪时读取 `KONTINUE_TRACE_TOKEN`。

PostgreSQL 在沙箱与模板记录上持久化保存了归属租户；历史未标记归属者的记录默认归属于 `local`。分叉出的子沙箱继承其父沙箱的所属租户。创建请求携带的幂等键（Idempotency-Key）作用域限定在“租户 + 沙箱记录生命周期”之内：即使在 API 实例替换重启后，完全一致的重试请求仍可找回原始凭证，而参数变更的请求则会触发冲突错误。创建与分叉接口会签发沙箱凭证；元数据查询、挂起与恢复接口则不返回凭证。

生命周期错误会伴随对应的 HTTP 状态码返回稳定的 `code` 与公开的 `error` 消息。失败的沙箱记录会报告 `failureCode: sandbox_failed` 以及通用的 `failureReason`；面向运维的诊断信息会连同请求 Trace ID（若有）一并记录在服务端日志中。

网关在转发 `ktd` 与应用端口请求时会校验沙箱凭证；已挂起的客体仅在 API 于生命周期锁保护下校验其作用域凭证通过后才会被唤醒。网关在将请求转发至应用端口前会剥离沙箱凭证。在新构建的 `ktd` 中，文件操作会 fork 一个以工作负载 UID/GID 1000 运行的辅助进程，并在打开路径前清除附加组（supplementary groups），由 Linux 文件权限规则直接约束打开操作。需重建基础镜像与黄金模板以部署更新后的客体二进制；既有的内存快照仍保留其捕获时所包含的 `ktd` 版本。

未配置租户凭证文件的本地独立运行 API 将作为单租户 `local` 运行。上述校验覆盖所有公开 HTTP 入口；工作节点 gRPC、CRI shim、PostgreSQL、Redis 与开发环境的 MinIO 服务均假定运行在受信任的集群网络内，开发部署清单在 Kind 内部使用 HTTP 通信。
