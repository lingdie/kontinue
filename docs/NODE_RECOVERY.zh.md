# 节点守护进程重启恢复

> 英文原版见 [NODE_RECOVERY.md](./NODE_RECOVERY.md)。

当独立的 `runsc` 沙箱仍在持有客体内存时，工作节点可以替换重启 `kontinued`。恢复的基本单元是单次资源分配，由节点名、Carrier 槽位与 Pod UID、沙箱 ID、执行代数（`execution ID`）、生命周期 ID（`lifecycle ID`）以及 `runsc` 容器 ID 共同唯一标识。

## 归属权与路由

1. 在分配恢复视图或创建运行时之前，节点会向 `/var/lib/kontinue-arena/cas/scratch/ownership` 写入一条私有认领记录（claim）。每条认领记录都会记载预期资源，并依次流转经过准备（preparation）、活跃使用（active use）与释放（release）阶段。文件刷盘（file sync）、原子发布以及目录刷盘（directory sync）共同保障该日志的持久性；节点本地锁确保同一时刻只有一个守护进程写入者。活跃记录中包含客体引导凭证（bootstrap credential）。
2. 守护进程启动时会先撤回其所属节点的路由，预留日志中记录的槽位，并检查 `runsc` 状态与 bundle 身份。它会通过 containerd CRI 校验 Carrier（包括 Pod UID、IP 地址与网络命名空间），随后探测客体身份并校验原始恢复视图。已物化的视图在守护进程替换期间会保留其目录与文件身份（inode/device）。对于通过校验的客体，节点会恢复其 CRI shim 映射以及检查点归属权。
3. Redis 在吊销路由时会同时校验节点、槽位、沙箱、执行代数与生命周期 ID。路由修复会在与挂起、删除相同的生命周期锁保护下，重新核查运行中的分配状态。在将挂起等待捕获（pending capture）的执行标为失败之前，API 会先查询原节点的持久化结果。对于无法恢复的终态丢失，其原因会保留在节点日志与 PostgreSQL 中；对外响应则返回 `failureCode: sandbox_failed` 以及通用错误信息。
4. 释放操作会核对原始分配，并落盘一条即使 RPC 响应丢失也能留存的回执（receipt）。若回执与认领记录在崩溃后同时存在，重试逻辑会校验二者身份一致性并完成认领记录的清理。在 Kubernetes 携带原 Pod UID 确认删除完成，或确认原 Pod 已彻底消失之前，API 会始终保留该分配记录。
5. 在执行 HeldInit 之前，节点会持久化完成激活所需的全部字段。若在激活过程中发生重启，只要 `ktd` 上报已完成当前生命周期，新守护进程仍可为原 Carrier 与 `runsc` 进程提交最终结果。检查点路径会在发布前连同请求哈希一起记录预期清单（expected manifest），从而在无需重复捕获同一快照 ID 的情况下恢复完整快照。

当 API 负责发布路由时，节点在认领记录落盘后用独立的两分钟超时继续激活。客户端此时断开连接不会中途终止恢复进程。释放和重放仍须等待该次激活退出临界区，路由仍由 API 在提交后发布。

本地快照清单缺失或 JSON 被截断时，节点可根据属主暂存回执恢复原快照 ID。节点核对清单、存储位置及全部引用对象，必要时从已校验的本地副本补齐远端数据，确认远端发布后再替换本地清单。仅使用本地存储时必须能验证所有本地对象。有效清单冲突、读取失败或缺少可验证的分片时，保留现场并停止确认。

## 运行故障测试

使用一个独立的两工作节点 Kind 集群，需部署 Kontinue、PostgreSQL、Redis、共享对象存储、gVisor 运行时、CRI shim，并确保两个工作节点均具备可用的 `/dev/fuse`。向两个工作节点提前导入包含 Python 与 `ktd` 的基础镜像。测试脚本会使用传入的 kubeconfig 与 context，并通过 Kind 控制平面的 NodePort 发送 HTTP 请求；脚本唯一会修改的节点标签，是在跨节点恢复测试期间临时将源节点移出调度放置范围。

```sh
python3 hack/test-node-recovery.py \
  --cluster kontinue-recovery \
  --kubeconfig tmp/recovery-kind/kubeconfig \
  --base-image ghcr.io/lingdie/kontinue/python-agent:dev
```

`live` 用例会在客体进程内启动一个 Python 监听服务，在内存中生成 8 MiB 随机字节。每次收到网关探测请求时，监听服务都会重新计算该实时缓冲区的 SHA-256 摘要，并返回摘要值及其 PID。测试会在两次守护进程替换前后比对这两个值，同时核查被接管的槽位、runsc 容器 ID 以及 Redis 归属者。随后它会执行挂起、从已物化视图恢复、再次击杀守护进程、删除沙箱，并验证运行时实例与恢复视图已彻底消失。

`views` 用例会创建一个固定（pinned）模板，检查活跃 L1 视图在 tmpfs 上是否与三个快照文件分别共享相同的设备号与 inode，并校验上报的拷贝字节数。接着替换守护进程、再次读取客体 RAM 标记，并验证释放该视图时仍保留模板的固定状态。`live` 用例还会记录来自 API、shim 与节点的完整解码检查点追踪信息，并校验物化 L2 恢复上报的写入字节数。

`missing` 用例会移除指定的 `runsc` 实例；`arenafs` 用例会在源节点挂起后恢复至冷工作节点，验证真实 FUSE 挂载存在并读取客体原始内存标记，随后终止提供服务的守护进程。这两个用例均要求 PostgreSQL 中产生失败记录、Redis 路由被清除，且连续三次网关请求失败。测试框架会检查保留的 ArenaFS bundle，然后显式删除该沙箱，并验证挂载点、暂存目录、视图与沙箱记录全部清除。

`large` 用例会在内存中保留 1 GiB 随机数据跨越挂起流程，随后让源节点守护进程下线，并在另一个工作节点上唤醒客体。该用例从同一起点开始计时，分别记录首次网关 echo 成功时间以及随后完整缓冲区校验和返回时间。校验和与 PID 必须全部一致；删除沙箱后目标节点挂载必须释放。可通过添加 `--case large` 单独运行此用例。

## 自产分片与重启

启用 [Arena 容量限制](OPERATIONS.zh.md#按-arena-容量暂停新分配)后，虚拟视图以外的目录需要位于同一设备上。节点超限时，已经验证远端副本的自产分片可以从本地释放。远端缺失的分片需要控制面核对原快照目录中的所有存活引用。节点重启会丢弃上一轮核对结果，下一轮重新发起请求。独立挂载下载页缓存的低空间测试需要关闭这两项容量限制。

## 恢复边界

- 该恢复路径要求原始工作节点存储、CRI Carrier 以及存活的 `runsc` 进程均完好无损。节点重启、宿主机磁盘丢失、跨机热迁移以及重建 gVisor 进程均不在本测试覆盖范围内。
- 按需加载的 ArenaFS 服务运行在 `kontinued` 进程内部。一旦其进程终止，客体已打开的页文件所依赖的视图即会失效。节点会保留该失败的分配状态直至显式执行释放。释放流程会停止由其持有的运行时，对照认领记录核验已断开挂载点的文件系统类型、来源、根目录与设备号，并移除空挂载点及经过校验的暂存目录。新版日志会记录底层目录 inode，以便在卸载后重试清理；当记录的已物化文件匹配时，工作目录回退清理也可恢复。
- 路由中断对外部是可观测的。受管路由使用 30 秒的归属租约，每 5 秒续约一次。节点守护进程启动时会在探测前先撤回路由；已进入的转发请求可继续执行至网关准入租约到期，而中断的请求可能需要客户端重试。
- 遇到瞬时检查错误时，系统会保持槽位预留并触发新一轮对账协调。未落入日志的分配需要运维人员人工介入排查。释放回执跨重启保留。启用 [Arena 预算](OPERATIONS.zh.md#按-arena-容量暂停新分配)后，重试保护期结束、原分配已清除且 Pod 和 CRI 实例均已消失后，节点核实其余认领记录的属主即可回收回执。尚未测量大规模集群的启动耗时。
- 激活中断场景下，对瞬时检查错误的重试窗口最长为 30 秒。恢复新的激活回执要求客体能够主动上报其生命周期 ID。当某个快照捕获尚未发布且其结果无法校验时，快照垃圾回收（GC）会持续阻塞。

## 验证记录 — 2026-11-20

本次测试实现对应分支 `codex/lifecycle-correctness` 上的提交 `e2f8fbc`。专用的 `kontinue-recovery` 集群包含 1 个控制平面与 2 个 ARM64 工作节点，环境为 Kind v0.33.0、Kubernetes v1.37.0、kindnet 及 runsc release-20261116.0，并使用独立部署的 PostgreSQL、Redis 与 MinIO。工作节点镜像内的 Linux `ktd` 二进制与本地构建产物的 SHA-256 完全一致。

- **存活客体（Live guest）：** 沙箱 `restart-c0ac609fbb4a` 在两次守护进程终止前后均返回客体 PID `5` 与内存标记 SHA-256 `4fffbef64830552eeeabfb1230d3e1e6c23764d08a956c1cbee398bce63bb40e`。第 1 代执行保留了 runsc `kt-WZY7NOIT7DLNAPBAPJJCB3RBP5`；挂起提交了快照 `snap-susp-0d435060bad4842bc2e9c911`；第 2 代执行在守护进程重启前后均保留了 runsc `kt-Y5ROI27IB2C2J6FWHWRHRHSF5F`。恢复后通过网关执行 exec 仍返回同一内存标记；执行删除后，第 2 代 runsc 实例与已物化视图均被移除。
- **缺失 runsc（Missing runsc）：** 移除 `kt-TJH54BZCMJOAHVONM2BLYKF7JL` 后，沙箱 `restart-6f8086abb2d1` 进入 `FAILED` 状态，原因为 `runsc instance is unavailable`。测试核验了 PostgreSQL 失败行、缺失的 Redis 路由、三次被拒的网关调用以及节点上保留的归属日志；随后显式删除成功。
- **断开连接的 ArenaFS（Disconnected ArenaFS）：** 冷工作节点在真实的 FUSE 挂载上恢复了沙箱 `restart-b1467dee57aa`，并正确返回其原始 RAM 标记。替换守护进程后，第 2 代进入 `FAILED` 状态，原因为 `restore view is unavailable: ArenaFS serving process exited`。PostgreSQL 保留了槽位 `slot-kt-carrier-2ec8574a`，Redis 路由已清除，网关返回 HTTP 503，工作节点保留了归属日志及 bundle `kt-STUS4CQXA35EDJTECC52PV74FZ`。
- **集群回归（Cluster regression）：** `make kind-e2e` 通过了模板烘焙、快照克隆、exec、两个在线分叉（live-fork）分支、挂起、8 路并发自动唤醒以及链路追踪采集。在恢复源节点标签后立即执行初次模板烘焙时，因启动尚未完成而在 9090 端口遇到 connection refusal；待守护进程开始提供服务后，完整重跑全部通过。守护进程重启期间，调度放置可能短暂看到前一次上报的心跳信息。
- **回归命令（Regression commands）：** `GOFLAGS=-count=1 make test` 通过了 Go 竞态测试集与 Rust 工作区测试；`go vet ./...` 与 `make build-linux-go` 均通过。在配置 `KONTINUE_TEST_POSTGRES` 与 `KONTINUE_TEST_REDIS` 指向独立临时 PostgreSQL 与 Redis 实例的环境下，`go test -count=1 -race -v ./internal/e2e ./internal/store` 全部通过；该测试包含了“新路由发布后延迟收到旧归属者失败报告”的场景，并验证了新执行代仍可正常准入流量。

## 评审跟进 — 2026-11-21

`kontinue-recovery` 集群上的评审构建使用了 API 镜像 `audit-f2fc5ed`，以及工作节点、网关与客体镜像 `audit-32cf0d2`。共通过 14 项 Kind 用例，涵盖模板发布、调度放置、激活、分叉、挂起、延迟释放、删除中断、租户隔离、文件与终端权限、冷放置取消、带存活客体的守护进程替换、缺失 runsc、断开连接的 ArenaFS 以及物理快照 GC。模板测试还在 CAS 发布后拒绝了 PostgreSQL 快照插入、替换了 API 实例，并随后验证了清单字节完全一致且克隆沙箱保留了预热标记。

`go vet ./...`、`go test -count=1 -race ./...` 与 Rust 工作区测试全部通过。基于临时 PostgreSQL 与 Redis 的集成测试验证了跨副本快照发布屏障、调度放置重放、独占冷预留以及 Pod/CRI 身份栅栏。

最后执行的一轮启动检查在两个工作节点均无空闲 Carrier 的条件下开始。24 个并发客户端发起的 40 次请求全部成功，Carrier 就绪 p95 为 1360.22 ms，首条命令完成 p95 为 2163.71 ms。本次数据为评审构建的回归检查结果，对照基线数据仍保留在 [docs/PLAN.zh.md](./PLAN.zh.md) 中。
