# 从黄金模板到沙箱实例

> 英文原版见 [TEMPLATE_TO_SANDBOX.md](./TEMPLATE_TO_SANDBOX.md)。
>
> 组件职责请参阅 [ARCHITECTURE.zh.md](./ARCHITECTURE.zh.md)，进度账本请参阅 [PLAN.zh.md](./PLAN.zh.md)，语言规范请参阅 [DEVELOPMENT_STANDARDS.zh.md](./DEVELOPMENT_STANDARDS.zh.md)。
> 接口：`POST /v1/templates` 用于烘焙模板；`POST /v1/sandboxes` 用于克隆沙箱。
> 代码位置：模板构建器位于 `internal/apiserver/template.go`，`CreateSandbox` 位于 `internal/apiserver/server.go`，`HydrateSlot` 位于 `internal/node/hydrator/service.go`，`PrepareRestoreView` 位于 `internal/node/arena/manager.go`，另包含 `crates/kontinue-runsc` 与 `crates/ktd`。

---

## 1. 什么是模板

Kontinue 模板并不是传统的容器镜像，而是对一个已完成预热的进程树所捕获的**无压缩拆分式 gVisor 快照**。

当节点上存在可用的预热 Carrier 时，创建沙箱会直接复用该 Carrier 既有的 Pod 与网络，挂载映射一个内存恢复视图，在后台恢复 gVisor 实例，并在 `ktd` 内部执行挂起初始化（held init）。当预热池为空时，API 会新建一个 Carrier Pod 并等待其完成注册。

---

## 2. 时序流程

```mermaid
sequenceDiagram
    autonumber
    participant Client as 客户端
    participant API as kontinue-apiserver
    participant DB as PostgreSQL
    participant Redis
    participant Node as kontinued
    participant Runsc as kontinue-runsc
    participant Ktd as ktd

    Client->>API: POST /v1/sandboxes
    API->>DB: 持久化 CREATING 状态与执行代数
    API->>Redis: 为当前生命周期预留 Carrier 槽位
    API->>DB: 提交精确的槽位分配记录
    API->>Node: HydrateSlot
    Node->>Node: PrepareRestoreView（L1、L2 或 L3）
    Node->>Runsc: OCI create 与 start
    Runsc->>Runsc: 将 start 重写为 runsc restore --background
    Node->>Ktd: POST /internal/init
    Ktd->>Ktd: 轮换令牌、注入环境变量、重设随机种子并解冻
    Node-->>API: 返回已落盘的激活回执
    API->>DB: 提交 RUNNING 状态
    API->>Redis: 发布受栅栏保护的路由
    API-->>Client: 201 Created
```

---

## 3. 烘焙流程保存的内容

`POST /v1/templates` 会冷启动一个构建器沙箱，执行 `warmupScript`，随后依次完成以下步骤：

1. `ktd` 冻结工作负载 cgroup。
2. API 调用 Kubelet 的 `POST :10250/checkpoint/{ns}/{pod}/{container}`。
3. `kontinue-cri-shim` 将该请求转发给 `kontinued`，后者执行 `runsc checkpoint --compression=none`。
4. Arena helper（或 Go 回退路径）剔除全零的 2MiB 分片，并对剩余非零分片计算 BLAKE3 哈希。

| 产物 | 典型大小 | 内容 |
| :--- | :--- | :--- |
| `checkpoint.img` | 几 MB | gVisor 内核状态、进程树、寄存器与已打开的文件描述符 |
| `pages_meta.img` | 很小 | 内存页索引 |
| `pages.img` | 数百 MB 至数 GB | 内存页数据，按 2MiB CAS 分片存储 |

`SnapshotManifest` 记录了分片哈希、全零页标记、`CompatibilityFingerprint`（兼容性指纹）、引导令牌以及可选的热点页访问顺序。

`pinInL1Tmpfs` 还会将黄金快照固定在各个工作节点的 tmpfs 中，以便后续同节点克隆时直接使用硬链接。

租户密钥（例如 `OPENAI_API_KEY`）不会保存在 `pages.img` 中，而是由 `POST /internal/init` 在恢复完成后动态注入。

---

## 4. 从模板到实例的四个步骤

### 4.1 认领槽位

`CarrierPoolReplenisher` 在沙箱节点上维护轻量级的 Carrier Pod。每个 Pod 均已提前分配 Kubelet `podUID`、CNI `eth0`、Pod IP 以及 `NetNSPath`。`CarrierPodWatcher` 会将就绪的 Pod 写入 `kt:pool:idle:{node}:{tier}`。

节点有前台激活时，补池器通过 `--active-refill-limit`（默认 2）限制该节点正在启动的备用 Carrier 总数，各 tier 共用额度。Pod 进入 Ready 后释放额度；激活结束后，后续巡检可补齐剩余缺口。冷请求仍可立即创建自己专用的 Carrier。

`CreateSandbox` 加载黄金快照、分配沙箱 ID、将 `ExecutionID` 设为 1 并签发访问令牌。随后 `SelectAndClaimSlot` 执行以下逻辑：

| 检查项 | 行为 |
| :--- | :--- |
| 硬件兼容性 | 拒绝 CPU 或 `runsc` 指纹与快照不匹配的节点 |
| 局部性 | 拥有 L2 命中的源节点优于拥有 L1 tmpfs 命中的节点，二者均优于仅考虑空闲内存的节点 |
| 认领 | 通过 Redis Lua `SPOP` 原子认领 |
| 预热池为空 | 通过指定 `pod.Spec.NodeName` 直接绑定新的 Carrier Pod，绕过调度器 |

API 随后携带槽位、快照、令牌与环境变量调用 `HydrateSlot`。

### 4.2 构建恢复视图

每次执行都会拥有一个独立且记录在节点归属日志中的恢复视图目录。

**L1 tmpfs：** 若模板已固定在节点上，则通过 `os.Link` 硬链接 `checkpoint.img`、`pages_meta.img` 和 `pages.img`。该视图位于与不可变固定文件同一 tmpfs 下的 `.views` 目录中。若硬链接失败，则回退至磁盘或按需加载恢复路径。通过硬链接创建的克隆共享只读内存页，写入操作则发生在实例各自的地址空间中。

**L2 NVMe：** 若全部非零分片均已存在于本地 CAS 中，则在本地磁盘上物化恢复视图。在源节点上恢复无需经过网络。

**L3 ArenaFS：** 启动阶段仅需获取体积较小的 `checkpoint.img` 与 `pages_meta.img`。`pages.img` 是通过 `go-fuse/v2` 暴露的虚拟文件。发生缺页读取时，依次查询本地 CAS、源节点 P2P 以及 S3/MinIO HTTP Range。全零分片直接跳过；预取器会优先预拉取已知的热点内存页。

在 `runsc wait --restore` 返回后，FUSE 视图仍会保持挂载，直到沙箱被释放时才卸载，从而确保客体稍后访问任意内存页时仍可按需拉取。

### 4.3 接入 Carrier 网络命名空间并恢复

`GVisorSandboxDriver` 会生成一份 OCI `config.json`：

1. 将网络命名空间设为 `Slot.NetNSPath`，使沙箱继续持有该 Carrier 的 `eth0` 与 Pod IP。
2. 主机名、启动参数及环境变量保持与检查点一致（发生漂移时 `validateRestoreSpec` 会拒绝恢复）；沙箱 ID、访问令牌与租户环境变量稍后通过挂起初始化（held init）注入。
3. 注解 `dev.gvisor.internal.restore.host-image-path` 指向恢复视图目录。
4. `kontinue-runsc` 注入 `--overlay2=root:self` 以使每个克隆拥有私有可写上层目录，剥离控制面注解，并将 `start` 重写为：

```text
runsc restore --image-path=<viewDir> --background=true --direct-io=off --detach <cid>
```

`--background=true` 允许进程在读取完 `checkpoint.img` 后立即恢复运行。后台执行的 `runsc wait --restore` 会上报恢复完成，且不会卸载 FUSE 视图。

`kontinued` 随后将新的容器哈希通知 CRI shim，使 Kubelet PLEG 保持静默，并确保后续检查点能够定位到该容器。

### 4.4 挂起初始化（Held Init）与受栅栏保护的路由

恢复完成的瞬间，客体进程仍停留在模板态：cgroup 处于冻结状态，内存中保留着旧令牌与旧主机名，PRNG 状态与快照一致，且尚未注入任何租户密钥。

`kontinued` 携带 `Expect: 100-continue` 与 `X-Bootstrap-Token` 向 `PodIP:49983` 发送 `POST /internal/init`。`ktd` 按顺序执行：

| 步骤 | 动作 |
| :--- | :--- |
| 1 | 若 `ExecutionID` 已过期，则返回 409 拒绝 |
| 2 | 将模板令牌替换为租户访问令牌，并仅在进程内存中保存 `envVars` |
| 3 | 混入全新的 256 位随机种子，重写 `/etc/machine-id`，并将主机名设置为沙箱 ID |
| 4 | 记录相对于快照时间的时钟偏移 |
| 5 | 解除 `cgroup.freeze`，使预热进程树继续执行 |

节点确认激活后，API 在 PostgreSQL 中提交 `RUNNING` 状态，随后发布受栅栏保护的 Redis 路由。网关在转发请求前会校验沙箱凭证与节点归属权。

---

## 5. 分叉（Fork）与恢复（Resume）

分叉与恢复共用同一条 `HydrateSlot` 激活路径，仅快照 ID 与执行代数（`ExecutionID`）不同。

| 调用 | 快照来源 | ExecutionID |
| :--- | :--- | :--- |
| `CreateSandbox` | 黄金模板 | `1` |
| 在线分叉（Live fork） | 运行中沙箱通过 `--leave-running` 捕获的检查点 | 父代数加 1，并分配独立的子沙箱身份 |
| 恢复（Resume） | 会话快照（相对父快照的 2MiB 差分镜像） | 上一次代数加 1；优先使用源节点 L2，否则回退至 L3 |

---

## 6. 代码索引

| 步骤 | 代码路径 |
| :--- | :--- |
| 模板烘焙 | `internal/apiserver/template.go` |
| 创建沙箱 | `internal/apiserver/server.go` `CreateSandbox` |
| 调度放置 | `internal/apiserver/placement.go` `SelectAndClaimSlot` |
| 池补齐 | `internal/apiserver/replenisher.go` |
| 槽位激活 | `internal/node/hydrator/service.go` `HydrateSlot` |
| gVisor 驱动 | `internal/node/hydrator/driver_gvisor.go` |
| Carrier 监听 | `internal/node/hydrator/watcher.go` |
| Arena 分级管理 | `internal/node/arena/manager.go` `PrepareRestoreView` |
| 缺页读取 | `internal/node/arena/lazy_reader.go` |
| FUSE 文件系统 | `internal/node/arena/arenafs_linux.go` |
| Redis 存储 | `internal/store/redis.go` |
| OCI 参数重写 | `crates/kontinue-runsc/src/main.rs` |
| 初始化与冻结 | `crates/ktd/src/lib.rs` |
| 生命周期示例 | `examples/demo_lifecycle.py` |

---

## 7. 系统不变量

1. **预热池激活复用 Carrier。** Carrier 补齐器在后台运行。释放槽位时，API 会保留旧分配记录，直至收到带 Pod UID 栅栏保护的删除确认或确认原 Pod 已不存在。
2. **硬件兼容性是硬过滤条件。** 除非调用方显式启用独立 gVisor 的纯文件系统 rootfs 路径，否则不兼容的 CPU 或 `runsc` 版本将被直接拒绝。
3. **密钥仅在恢复后注入。** 模板 `pages.img` 中不包含任何租户密钥。
4. **`ExecutionID` 为路由、删除与 `ktd` 初始化提供栅栏保护。** 过期恢复无法覆盖更新一代的生命周期。
5. **共享读取、私有写入。** 多个实例共享 L1 与 L2 内存页；rootfs 的写入全部落入各自的 `overlay2=root:self`。
6. **视图生命周期长于 `wait --restore`。** `--background=true` 会在所有内存页读取完毕前返回。FUSE 视图将一直保留至沙箱释放，防止后续缺页读取丢失。
