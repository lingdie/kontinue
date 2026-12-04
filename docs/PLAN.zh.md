# Kontinue 分阶段计划与进度账本

> 本轮优先级见下方迭代路线。第 0 节起按日期保留历次设计与实测记录。[英文进度账本](./PLAN.md) · [架构](./ARCHITECTURE.zh.md) · [开发规范](./DEVELOPMENT_STANDARDS.zh.md)

---

## 2026-12-03 迭代路线

**建议本轮交付一个能长期运行有状态 Agent 的 Kubernetes 试点。** 使用者能从预热的 Python 模板创建沙箱，在兼容节点上从挂起点继续执行，还能从同一现场分叉两个独立分支。维护者需要知道中断后能恢复到哪个数据点、单节点能承受多少持续流量，以及需要预留多少磁盘。下列周次按一个后端小组估算，目标集群与业务负载仍待选定。

基线取本地 `main@66df5b8` 和 12 月 3 日工作区。模板克隆、挂起、跨节点恢复、分叉和共享卷均已有实现和演练。旧账本里列为待办的出站白名单已在 Linux worker 安装，Webhook 投递也已使用数据库队列和租约领取消费。当前补池改动及两份 C16 报告尚未提交，按候选方案评估。[激活实现](../internal/apiserver/activation.go) · [分叉实现](../internal/apiserver/fork.go) · [出站规则安装](../internal/egress/namespace_linux.go) · [Webhook 队列](../internal/store/webhook_queue.go) · [共享卷实测](./SHARED_VOLUMES.md)

### 第 1 周 · 修复检查点重放，建立回归基线

- **第一项改动**是在 `TestPublishedCheckpointRecoversBeforeReceiptCommit` 增加“属主回执已落盘，本地 manifest 被截断，控制器重启”的回归，再修复 `RecoverCheckpoint`。当前函数先读本地清单，解析出错即返回，甚至还没有检查远端。分别验证远端已发布、远端未发布但暂存对象齐全两种情况。两者都应恢复原快照 ID，在兼容节点核对 PID 与内存摘要。另加有效清单与回执摘要冲突的用例，断言明确报错并保留两份证据。[重放入口](../internal/node/arena/checkpoint.go) · [属主回执测试](../internal/node/hydrator/checkpoint_test.go) · [双节点 capture-scratch 演练](../hack/test-node-recovery.py)
- 同期隔离 PostgreSQL 和 Redis 集成测试的固定 ID、事件和槽位。在同一套可丢弃的依赖上连续跑两轮，再并行跑两份，各轮只清理自己的数据。为核心 Go、Rust 和部署代码的 PR 接入快速回归，保留真实 Kind 故障演练作发布验收。现有 benchmark 工作流的 push 触发范围主要是压测工具自身。[固定卷与分叉夹具](../internal/store/volume_refs_test.go) · [存储测试](../internal/store/store_test.go) · [现有 CI](../.github/workflows/benchmark.yml)

### 第 2–3 周 · 给节点本地数据设容量上限

- 先统计本地产生的分片、快照目录和释放回执各占多少字节与 inode，建立存活引用。现有回收器会清理下载到 `page-cache` 的页，捕获写入的 `cas/chunks`、快照文件及执行回执有各自的恢复责任。先输出一次模拟回收清单，再回收已证明可重建或已失去引用的数据。回执保留期应覆盖重试窗口，并保住旧请求对新执行代的隔离。[节点缓存](../internal/node/arena/page_cache.go) · [执行归属与回执](../internal/node/hydrator/ownership.go) · [Pod UID 退役记录](../internal/node/hydrator/retirement.go)
- **验收**用固定活跃沙箱数循环创建、挂起、恢复和删除，在预算磁盘上记录高低水位、inode 和重启耗时。可回收空间应回到预算内。暂停对象存储、在回收中途重启，再验证待发布快照、共享页、活动恢复和迟到的释放请求。仅本地可用的数据占满预算时，应报告容量不足并保留可恢复数据。[已有磁盘压力演练](./NODE_RECOVERY.md#downloaded-page-cache)

### 第 2–4 周 · 定出并发容量与默认补池策略

- 这项可与磁盘工作并行。以“提交 create 到经 Gateway 收到正确的首条命令输出”为主指标。在两个共享一台 VM 的 arm64 Kind worker 上，全热 C16 正常巡检组每策略 192 个样本，旧策略与限 2 个在途备用 Pod 的 P95 分别为 **616.1 ms 和 852.6 ms**。强制重叠组每策略 256 个样本，分别为 687.7 ms 和 781.1 ms，差值区间跨零。另一配对实验把生命周期锁连接从 12 增至 24，连接等待 P95 从 288.8 ms 降至 6.8 ms，首条命令 P95 却从 650.4 ms 升至 2,890.3 ms。当前发布建议沿用已提交的补池行为，保留候选改动用于对照。
- 固定模板、运行时、池深和硬件，逐次只改一个变量。分别测全热 C1/4/8/16、耗尽池后的冷回退、不等池回满的持续混合负载。复用现有基准，把连接等待、节点激活排队、原生 restore、首条命令串到同一请求，输出成功率、P50/P95/P99、吞吐、冷回退率和恢复空闲水位耗时。优先验证按 worker 限制同时激活数，保留执行代与路由发布约束。[基准入口](../benchmark/bench.py) · [锁与激活顺序](../internal/apiserver/activation.go)
- **默认值决策**要求按整对批次重采样后，首条命令 P95 节省量的 95% 置信区间下限高于零，并在持续负载下同时核对错误率、冷回退率和补池恢复时间。可接受的权衡取决于试点负载。若收益不稳定，交付测得的每节点容量和适用参数，继续使用已提交的默认策略。

### 第 5–6 周 · 在首个目标集群验证一次完整交付

- 第 1 周就确定试点的发行版、兼容 CPU/runsc 组合、独立宿主机、共享存储及预期负载，提前准备环境。用 Helm 从镜像仓库按摘要安装，经实际 Ingress 和通配域名完成首条命令、跨节点恢复与共享卷读写。将现有 Python 内存模板示例串成验收工作负载，核对模板预热标记、恢复进程的 PID 与内存、两个 fork 分支的独立写入和凭证、最终资源清理。[安装与升级](../deploy/production/README.md) · [内存模板示例](../examples/demo_memory_template.py) · [卷验收](./SHARED_VOLUMES.md)
- **试点放行条件**为在目标负载下通过一次持续运行和一次故障演练。建议首轮持续 24 小时，记录磁盘增长和首条命令尾延迟。对已完成挂起且已发布的快照演练源宿主机丢失，另测数据库切换与对象存储中断。记录恢复服务耗时、实际恢复到的数据点及受影响的运行中请求。形成一页支持矩阵，写明可用节点组合、存储版本、每节点并发与磁盘预算。现有 NFSv4.0 演练可作基线，使用 NFSv4.1 或其他 CSI 时须在选定组合上重测 rename、挂载和恢复。[灾备验收](./DISASTER_RECOVERY.md) · [NFS 实测范围](./SHARED_VOLUMES.md)

试点后的产品优先项建议是把已验证的有状态 Python Agent 工作流交给首批用户，用他们的执行、分叉与恢复数据决定下一轮 SDK 改进。GPU 快照、新运行时和桌面接入留待出现相应工作负载时评估。

---

## 0. 当前进展

### 架构评审跟进 · 2026-11-20

交付目标是在两个 Kind 工作节点上建立本地可复现的完整生命周期。当某次操作被中断后，PostgreSQL 必须能明确识别预期的执行代与快照，Redis 必须仅向已核验的归属者放行流量，而恢复流程要么继续完成该次操作，要么暴露出保留了清理所需资源的失败状态。同一套部署还必须强制执行公开凭证边界，并测量调用方从发起请求到真正获得可用客体的实际等待耗时。

1. **创建、恢复与节点归属权：** 中断调度放置及向 `RUNNING` 状态的流转；在进程替换前后比对 PostgreSQL 执行代数、Redis 路由、Carrier UID、runsc ID 与客体 PID；将旧执行代的释放延迟到新执行代已开始提供服务之后。节点替换、被拒绝的放置写入、两次被拒绝的 `RUNNING` 提交以及第 2 代启动后延迟第 1 代释放，均已取得 Kind 集群实证。
2. **挂起与分叉（Fork）：** 中断检查点发布、子沙箱创建以及子沙箱激活。挂起前已成功完成的客体写入必须在恢复后得以保留；网关必须在捕获检查点前排空已准入请求。对已恢复的父沙箱执行分叉，证明每个目标子沙箱均只启动一次、拥有独立身份并继承父沙箱的内存标记；对部分完成的分叉发起重试时，必须能恢复出相同的子沙箱集合。
3. **快照发布与垃圾回收（GC）：** 在集群对象存储中让两个快照共享同一个分片；中断发布流程并令其中一个存活清单不可读；记录回收前、中、后的对象存在性。仅当某分片彻底不可达且无其他引用时才可删除，且当存活集合恢复可读后 GC 必须能够继续推进。
4. **租户与客体权限：** 使用两个测试租户及工作负载身份访问生命周期 API、模板接口与客体 API。验证读取与挂起响应中不包含工作负载密钥、引导凭证与访问令牌；验证每个客体入口对允许的文件访问正常放行，并对常规 Unix 权限不足的场景予以拒绝。
5. **启动开销与检查点路径：** 测量每次请求从提交创建到首条命令完成的总耗时，汇报样本量、并发度、预热池命中率、实际拷贝字节数，以及预热命中与冷回退各自的 p50/p95。借助检查点链路追踪数据判断 Kubelet/CRI 往返路径是否值得改动，并将实测延迟对照既有目标记录下来。
6. **集成验收：** 将单个记录版本部署到 `kontinue-recovery` 集群。运行 Go 竞态测试、Rust 工作区测试、PostgreSQL/Redis 集成测试、标准 Kind E2E、上述故障注入用例及性能基准测试。记录镜像版本、执行命令、断言结果以及尚存的故障边界，逐阶段以各自实证闭环。

节点恢复基线及其边界记录在 [NODE_RECOVERY.zh.md](./NODE_RECOVERY.zh.md) 中。针对创建与恢复场景，`hack/test-activation-replay.py` 在提交 `c10db69` 上注入数据库提交拒绝故障并终止 API 进程：第 1 代保留了 runsc PID 15494，第 2 代保留了 PID 15870；在两次故障中，提交成功前路由均保持缺失，提交恢复后网关命令随即触达同一运行中进程。

**修订版本 `d64d246` 上的生命周期验证：** 在 `kontinue-recovery` 集群上使用 `docker.io/kontinue/python-agent:r4` 运行了 `hack/test-activation-replay.py` 默认测试集。测试通过按沙箱粒度的 PostgreSQL 触发器注入错误，并在每次故障后移除触发器：

- 重启替换后的 API 在 `slot-kt-carrier-f487588a` 上成功恢复了原有的 Redis Carrier 预留。分别在创建与恢复用例中拒绝 PostgreSQL `RUNNING` 提交时，两个用例仍各自保留了 runsc PID 15959 与 16606。
- 从第 2 代父沙箱分叉出恰好两个第 3 代子沙箱。拒绝第二个子沙箱插入时数据库中保留零行子记录，随后两个子沙箱身份一并提交成功。拒绝其中一个子沙箱的激活提交时，其路由保持缺失；API 替换重启后，两个子沙箱保留了 runsc PID 19013 与 19079，各自持有独立令牌，并同时保留父沙箱的内存标记。使用相同幂等键重放请求仍返回相同的两个子沙箱 ID。
- 已准入的前台写入请求阻塞延迟了挂起操作，并在恢复后完整留存；整个中断捕获期间后续发起的网关写入请求均失败。在同时替换 API 与节点守护进程后，节点针对 `snap-susp-424d4313d2d14f93839d2cad` 返回了原始捕获回执，恢复后的状态仅包含挂起前已确认的那次写入。

**修订版本 `d0a53de` 上的释放与 GC 验证：** 同一测试套件中的 `release` 用例重放了第 1 代释放请求并收到了原始 Pod UID；携带第 1 代标识针对新槽位发起的请求被拒绝；第 2 代保留了 runsc PID 21827、其 Redis 路由以及正常的网关访问能力。

下方的可选测试直接使用了集群 MinIO 中的真实对象。一个缺失的存活清单与一条代表未发布沙箱捕获的独立 PostgreSQL 记录，各自均阻止了三个测试夹具分片的清理。发布完成后，API 成功回收了独占分片并保留了两个共享分片。随后模板故障测试在构建器持有已建立的上传连接期间停止了 MinIO、终止了 API 并保持元数据提交处于阻塞挂起状态；新 API 成功恢复了快照 `snap-golden-563174d2498ca5644c88d35e`，GC 保留了被引用的分片，构建器分配得以释放，且克隆出的沙箱正确返回了预热标记。该测试对应的构建器实现为 `bcb38fc`。

```sh
KUBECONFIG="$PWD/tmp/recovery-kind/kubeconfig" KONTINUE_GC_KIND=kontinue-recovery \
  go test -count=1 -v ./internal/e2e -run '^TestKindSnapshotGC$'
```

### Kind 最终验收 · 2026-11-21

本次测试运行时版本为 `codex/lifecycle-correctness` 分支上的 `d974d75`。专用的 `kontinue-recovery` 集群包含两个共享 12 vCPU、11.7 GiB 内存 Docker 虚拟机的 ARM64 工作节点，环境为 kindnet、Kubernetes v1.37.0、containerd 2.3.4 及 runsc release-20261116.0。API、网关与节点守护进程使用镜像标签 `recovery-1795204582`。两个工作节点均导入了 `docker.io/kontinue/python-agent:files-v2`（内含基于 `917650c` 构建的 Linux `ktd`，清单摘要 `sha256:31509fb97a65a4535aabee60983e24b33fb839ded6df6ff974f2a7da4c960788`）。同一修订版本构建的 CRI shim 在两个工作节点上的 SHA-256 均为 `cc08caadc2aeac48ea083c28d24c8781e3a7bb0dd3a5f2ee8af8748c9c2155eb`。集群使用独立部署的 PostgreSQL、Redis 与 MinIO。

1. **资源分配与归属权：** 重启替换后的 API 复用了 Redis 预留 `slot-kt-carrier-0645ee49`。在 PostgreSQL 拒绝最终写入时，创建保持了 runsc PID 82330，恢复保持了 PID 82786，二者路由均在最终提交成功后才出现。延迟到达的第 1 代释放请求未影响正在通过 PID 85502 提供服务的第 2 代实例。中断的删除操作重放了原始节点回执并移除了元数据行；新守护进程还完成了由旧版二进制创建的已断开挂载的待删除请求，沙箱 `sbx-c388331f5a98` 返回 404 且工作节点上不再存在该挂载、视图或暂存目录。
2. **挂起与分叉：** 挂起前已准入的网关写入在同时替换 API 与节点守护进程后，仍留存于快照 `snap-susp-c70cc1fd339142b23e7896ba` 中；后续写入均被拒绝。第 2 代父沙箱分叉出两个第 3 代子沙箱，均携带预期 RAM 标记、独立凭证，且在提交中断前后维持 runsc PID 84480 与 84538 不变；重放同一分叉幂等键返回相同的两个子沙箱。
3. **快照发布与 GC：** 在 MinIO 侧中断了构建器的上传并击杀了 API 进程后，发布流程成功恢复出 `snap-golden-149e896e6de214ddfadf664e`，随后克隆出的沙箱正确返回了预热标记。夹具 `gc-k3kgmzdliw42` 分别独立模拟了扣留存活清单与未发布捕获状态，二者均阻止了物理清理；待发布完成后，MinIO 保留了两个共享分片并删除了独占分片。
4. **权限与租户隔离：** 租户 A 的 GET 与挂起响应均不含工作负载环境变量与凭证。租户 B 无法列出或使用租户 A 的模板，无法控制或唤醒其沙箱，也无法访问其应用端口。两个链路追踪端点均拒绝了租户凭证。文件 API 创建了一个归属于 UID/GID 1000 的二进制文件；将其权限设为 `000` 后，通过文件 API、exec 与 WebSocket PTY 进行的读写均被拒绝。命令退出时正确发送了 WebSocket close 帧，随后的挂起操作顺利完成。
5. **检查点路径决策：** 保留原生 Kubelet 检查点及其描述符 tar 包方案。针对 `snap-susp-3d54bc3b8c9794083325eb1f`，API 到 Kubelet 耗时 113.82 ms，CRI shim 耗时 111.85 ms，节点执行耗时 109.66 ms（其中 gVisor 检查点耗时 26.48 ms，摄取耗时 79.24 ms，含上传 MinIO 的 68.49 ms）。以上均为嵌套耗时，节点执行之外的实测区间开销仅为 4.16 ms。跨过 Kubelet 时 API 与 CRI 的 Trace ID 会发生变化，测试通过匹配 Carrier、时间戳与描述符路径，并利用 Trace ID 关联 shim 与节点侧数据完成串联分析。
6. **集成回归：** Go 竞态测试集、Rust 工作区测试、`go vet`、Linux amd64/arm64 交叉编译以及基于临时 PostgreSQL 与 Redis 的集成测试全部通过。在 Kind 集群上，标准 E2E 在 207 ms 内服务了全部 8 个并发唤醒请求并采集到 21 个 Span；带认证的 Python 示例完整验证了文件操作、活跃应用端口、分叉、HTTP 唤醒与清理。在实时重启恢复用例中，两个客体执行代均保留了 8 MiB 客体缓冲区的 PID 与 SHA-256。移除 runsc 或击杀提供服务的 ArenaFS 进程均会产生 PostgreSQL 失败记录、撤回 Redis 路由并在网关侧返回 HTTP 503；在观测到 `restart-c09733257929` 进入该隔离态后，显式删除返回成功，移除了挂载、暂存目录与视图，此后 GET 请求返回 404。

**Kind 上到达首条命令的耗时：** 每次采样均从客户端即将提交 create 请求前开始计时，到确认网关从 `/bin/echo` 返回 `ready` 为止。每轮测试前均先烘焙一个已固定的模板；在请求开始前采样 Redis 空闲计数，测试过程中补齐器保持运行。全部 72 次创建与命令执行均成功，且每个样本都使用了 L1 tmpfs 视图并上报准备该视图的写入字节数为 0。冷 Carrier 同样可以使用热内存快照。

| 请求数 / 并发度 | 初始空闲 Carrier 数 | 预热命中数 | 预热命中 p50 / p95 (ms) | 冷回退数 | 冷回退 p50 / p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 / 1 | 3 | 13 (81.25%) | 60.39 / 96.65 | 3 | 728.94 / 904.85 |
| 16 / 4 | 20 | 16 (100%) | 143.98 / 162.60 | 0 | — |
| 40 / 24 | 9 | 14 (35%) | 244.00 / 1190.55 | 26 | 1686.75 / 3785.82 |

更早一轮 16 请求、4 并发的测试同样全部命中预热（初始空闲 19 个），实测 p50 / p95 为 449.47 / 509.12 ms；最终轮结合了同文件系统 L1 硬链接与精确引用 rootfs 准备逻辑，固定文件与克隆视图上的全部三个检查点文件具有完全一致的 device/inode 对。另一次独立的 L2 恢复物化写入了 13,458,661 字节。全预热 4 并发轮次在 p95 满足了 400 ms 参考指标；高突发场景下即使预热命中也超过了该指标，而冷 Carrier 供给耗时则处于秒级。清理后 PostgreSQL 中不再残留这 72 个基准测试沙箱 ID 的记录。

**携带 1 GiB 常驻数据的跨节点唤醒：** 在 `2d2f1cc` 上进行了三轮试验，均在使源节点守护进程下线后，通过已挂载的 ArenaFS 视图在目标节点上验证 echo 与完整随机缓冲区校验。三次 echo 分别在 367.36、413.08 与 373.34 ms 内完成，匹配的 PID 与全缓冲区 SHA-256 分别在 4.55、3.71 与 4.34 s 后返回。最终运行时按首轮相反方向重复了该测试：沙箱 `restart-625d36320885` 在 470.00 ms 返回首次 echo，并在 2.68 s 由客体 PID 5 返回原始 SHA-256 `fac5aaa7ca70e06624e15c111408c5e2b7571276378fb3e0bc69a8a870020d09`。显式删除移除了健康的 FUSE 挂载与暂存目录。四次测试中有两次 echo 超过了 400 ms（上述计时包含了宿主机 Docker exec 拉起 NodePort 客户端的开销）。

**结果适用范围：** 本轮验证覆盖了公开租户 API、网关、客体 Unix 身份以及进程替换重启场景。接管恢复要求工作节点磁盘、Carrier 与 runsc 存活；丢失 ArenaFS 服务进程会触发该分配隔离并撤回流量。重建基础镜像与模板可部署新版 `ktd`，而既有的客体内存快照仍保留捕获时打包的版本。每租户网络出向隔离、工作节点存储丢失以及控制面数据库故障切换仍属于后续独立工作。

**在已备测试集群上的复现步骤：** 将 `KUBECONFIG` 指向专用集群（Kind 凭证 Secret 中配置了两个租户）。为了让本机工作站上的 HTTP 客户端连通集群，分别通过两个 `kubectl -n kontinue-system port-forward` 进程暴露了 `svc/kontinue-apiserver 38281:8081` 与 `svc/kontinue-gateway 38280:8080`。导出本地租户凭证 `KONTINUE_TENANT_TOKEN` 用于基准测试与示例脚本，导出管理员追踪凭证 `KONTINUE_TRACE_TOKEN` 用于拉取示例链路追踪。两套故障测试工具通过控制平面的 NodePort 通信，以便在服务进程替换时能够中断在途请求。

```bash
export KUBECONFIG="$PWD/tmp/recovery-kind/kubeconfig"
export BASE_IMAGE=docker.io/kontinue/python-agent:files-v2
export API_URL=http://127.0.0.1:38281 GW_URL=http://127.0.0.1:38280
export KONTINUE_API_URL="$API_URL" KONTINUE_GATEWAY_URL="$GW_URL"
GOFLAGS=-count=1 make test
go vet ./...
make build-linux-go
# 将 KONTINUE_TEST_POSTGRES 与 KONTINUE_TEST_REDIS 指向临时测试实例
go test -count=1 -race -v ./internal/e2e ./internal/store
make kind-e2e
python3 examples/demo_lifecycle.py
args=(--cluster kontinue-recovery --kubeconfig "$KUBECONFIG" --base-image "$BASE_IMAGE")
python3 hack/test-activation-replay.py "${args[@]}"
KONTINUE_GC_KIND=kontinue-recovery go test -count=1 -v ./internal/e2e -run '^TestKindSnapshotGC$'
python3 hack/test-node-recovery.py "${args[@]}"
BENCH_MODE=startup BENCH_SANDBOXES=16 BENCH_CONCURRENCY=4 python3 hack/benchmark_overflow.py
BENCH_MODE=startup BENCH_SANDBOXES=16 BENCH_CONCURRENCY=1 python3 hack/benchmark_overflow.py
BENCH_MODE=startup BENCH_SANDBOXES=40 BENCH_CONCURRENCY=24 python3 hack/benchmark_overflow.py
```

### 冷 Carrier 突发压测跟进 · 2026-11-21

基线版本为运行时 `d974d75`（镜像标签 `recovery-1795204582`），优化版本为 `f5d45a4`（镜像标签 `recovery-1795206040`）。二者在同一对 Kind 工作节点上使用完全相同的网关配置、Carrier 镜像、默认池水位线与客体镜像。表格每个单元格汇总了 3 轮压测，每轮由 24 个并发客户端发起 40 次请求。计时从提交创建 POST 前立即开始，到网关返回经过校验的 `/bin/echo ready` 结果为止。已固定的模板在计时前预先烘焙完成；百分位数采用基准脚本既有的对成功请求排序后取整排名算法。

| 初始空闲 Carrier 数 | 运行时版本 | 成功数 / 尝试数 | 全部成功请求 p95 (ms) | 预热命中 p95 (ms) | 冷回退 p95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 19（9 与 10） | 基线 | 120 / 120 | 2976.26 | 1198.87 (68) | 3551.79 (52) |
| 19（9 与 10） | 优化 | 120 / 120 | 2772.15 | 695.54 (57) | 2785.87 (63) |
| 0（0 与 0） | 基线 | 107 / 120 | 3063.95 | 1314.53 (15) | 3063.95 (92) |
| 0（0 与 0） | 优化 | 120 / 120 | 2674.62 | — | 2674.62 (120) |

基线版本在工作节点刚发现冷 Carrier 时就将其直接暴露进公共空闲池，导致后续其他请求将其作为预热命中抢走，而原发起方只能一直等待直至超时。这解释了零空闲基线组中为何出现了预热命中，也使默认层级对比中的预热/冷回退分布发生偏移。零空闲基线组的百分位数仅统计其 107 次成功请求，其余 13 次失败拉高了 5% 以上的长尾。在初始池完全为空的情况下，优化版本三轮各自的 p95 分别为 2898.91、2350.08 与 2226.92 ms。

现在，每个主冷启动 Pod 都会携带生命周期标签与一个短寿命的精确槽位预期。工作节点会原子性地将就绪 Carrier 发布至该生命周期的持久化预留中；一旦预期过期或被取消，延迟到达的 Carrier 才可进入常规空闲池。调度放置会在兼容节点间均衡在途冷启动负载；工作节点将 CRI start 事件与周期性发现合并，并并行检查 4 个新 Carrier；API 直接在 Redis 上等待，不再为每次冷请求执行跨工作节点的全量扫描。

在默认层级测试中，等待 Carrier 就绪的实测 p95 从 2726.88 ms 降至 1361.40 ms。优化后的冷路径追踪仍测得获取 PostgreSQL 生命周期锁的 p95 达 1336.21 ms。一项将生命周期锁连接池扩大到 32 个的试验虽然缩短了该队列等待，但加剧了 kubelet 竞争，反而使默认层级的冷回退 p95 升至 3556.06 ms；另一项将每个工作节点在途冷 Pod 启动上限设为 6 的试验使零空闲组 p95 恶化至 3971.02 ms。最终运行时保留了原有的数据库连接预算，并未在供给路径中保留这两项试验改动。

使用前述已备集群说明中的 API/网关端口转发与租户令牌运行以下命令。零空闲模式会为每轮运行使用独立于默认层级补齐器的专属 Carrier 层级，并在发起请求前校验每个工作节点上该层级的 Redis 空闲计数。

```sh
BENCH_MODE=startup BENCH_SANDBOXES=40 BENCH_CONCURRENCY=24 python3 hack/benchmark_overflow.py
BENCH_EMPTY_POOL=1 BENCH_MODE=startup BENCH_SANDBOXES=40 BENCH_CONCURRENCY=24 python3 hack/benchmark_overflow.py
```

Go 竞态测试集、Rust 工作区测试、`go vet` 以及基于 PostgreSQL 与 Redis 的存储集成测试全部通过。优化后的部署还通过了 `make kind-e2e`、两套故障注入测试套件以及 MinIO 物理 GC。节点回归覆盖了 1 GiB 跨节点校验和、守护进程接管存活客体以及显式移除断开连接的 ArenaFS 视图。清理后，PostgreSQL 中已无基线、调优试验与最终运行所涉及的 1120 个沙箱 ID 记录。

### PostgreSQL 生命周期锁与 Carrier 就绪耗时跟进 · 2026-11-21

本次跟进使用了相同的两个 Kind 工作节点与零空闲 Carrier 层级，每组队列均运行三轮“24 并发客户端发起 40 次请求”。全新基线（`f5d45a4` 运行时）的首条命令 p95 为 2576.51 ms，失败率 0/120；生命周期锁获取耗时 p50 / p95 为 862.24 / 1326.81 ms，等待 Carrier 变为可认领耗时 743.92 / 1080.70 ms，Pod Create 步骤耗时 10.72 / 36.89 ms。

带埋点的对照组（`b7859f2`）保持相同的生命周期锁作用域：仅获取数据库连接就耗时 1022.40 / 1371.16 ms，而 advisory 查询及其周边开销（按单次请求差值计算）仅为 0.28 / 3.40 ms。将每池连接数调至 16、18 与 20 的三组试验测得的首条命令 p95 分别为 2650.70、2666.89 与 2656.16 ms，三组均完成了 120/120 次请求，但相对于全新基线均推高了 Carrier 就绪阶段的 p95，因此最终部署保留了原有的连接预算。

现在的沙箱激活流程在持有生命周期锁期间持久化执行意图，并启动或重新关联精确对应的冷 Pod；随后在只读等待目录状态期间释放该锁。节点仅在匹配的预期仍有效时才能发布就绪预留。API 在重新获取锁后，会再次读取执行代数、生命周期 ID 与状态，确认无误后再认领共享容量或激活客体。并发的幂等创建请求可复用同一个等待中的 Pod；删除请求可在就绪前清除预期或归还尚未使用的预留，且过期的等待者绝不会错误激活同 ID 的新沙箱。

按已备集群说明配置管理员追踪凭证 `KONTINUE_TRACE_TOKEN` 后，启动基准脚本会将各请求分阶段耗时以及匹配到的创建链路追踪数写入 JSON 报告。生命周期耗时包括初始获取锁与后续重新获取锁（含重试）的总时间，PostgreSQL 获取连接的耗时嵌套统计在其中；Pod Create 与就绪等待使用独立 Span。下表按请求分别计算各阶段百分位数，因此各阶段的百分位排名彼此独立。

| 阶段 | 带埋点对照组 p50 / p95 (ms) | 最终运行时 p50 / p95 (ms) |
| --- | ---: | ---: |
| 生命周期锁获取与重获取 | 1022.53 / 1371.22 | 5.53 / 63.88 |
| PostgreSQL 连接获取 | 1022.40 / 1371.16 | 0.40 / 59.66 |
| Carrier Pod Create | 15.54 / 50.73 | 18.61 / 43.31 |
| Carrier 就绪等待 | 923.96 / 1261.13 | 1381.40 / 2062.51 |
| 创建至首条命令完成 | 2150.08 / 2887.29 | 1719.44 / 2549.92 |

两组带埋点队列均匹配到 120/120 条请求链路追踪。采用无锁等待的初版 API `52633fc` 测得汇总首条命令 p95 为 2186.16 ms；加入重试计时的最终 API 镜像 `startup-5f1f3a7` 三轮 p95 分别为 2597.21、2201.89 与 2402.06 ms。合并两组基线与两组优化队列后，**首条命令 p95 从 2784.50 降至 2413.97 ms（下降 13.3%）**，失败率维持 **0/240 → 0/240**。这四个队列中的每次请求均走冷启动路径（16/18/20 连接试验未计入）。Carrier 就绪等待由此成为占比最大的实测阶段。

锁作用域修订版通过了 Go 竞态与 Rust 测试、`go vet`、Linux 构建、PostgreSQL/Redis 集成测试、在线 Kind E2E、生命周期重放、快照 GC 与节点恢复测试。新增的 `cold-placement` 用例暂停了两个节点上的发现进程，验证了等待期间删除能够完成、过期请求返回 409，且并发重试复用同一替换 Pod 与 runsc 实例。最终带埋点镜像再次复跑了 Kind E2E 与该用例；清理后 PostgreSQL 中未残留测试沙箱 ID 记录，两个工作节点均处于 Ready 状态。

### Carrier 启动阶段拆分跟进 · 2026-11-21

两工作节点 `kontinue-recovery` 集群沿用了上一轮的客体镜像、Carrier 镜像、池水位线与 PostgreSQL 连接预算。零空闲基线采用 API 镜像 `startup-5f1f3a7`，最终 API 与工作节点使用 `recovery-1795208410`（运行时 `dbb4382`），二者均采用 50m 的 Carrier CPU 上限，每组队列均跑三轮 40 请求、24 并发压测。前文提及的 2062.51 ms Carrier 就绪 p95 来自同一基线代码的另一次运行。

两边带埋点队列各成功关联了 120/120 个 Carrier：API 侧基准记录了真实 Carrier Pod 名称与 Pod Create 成功响应时间；containerd 日志确定了 Pod UID、沙箱 ID 与占位容器 ID；CRI start 事件提供了占位容器的启动时间戳并独立核对了 Pod UID；临时包装器记录了 kindnet CNI ADD 成功耗时；节点侧带时间戳的注册日志对应 Redis 注册成功时刻。在交替进行的常规路径对比测试中已移除这些临时包装器。

| 阶段 | 50m 基线 p50 / p95 (ms) | 网络确认即发路径 p50 / p95 (ms) |
| --- | ---: | ---: |
| Pod Create 确认到首次 CRI 调用 | 66.88 / 166.80 | 74.12 / 225.82 |
| 实测 CRI 调用之外的 Kubelet 间隙（含上一行） | 110.24 / 208.71 | 153.61 / 339.14 |
| CRI `RunPodSandbox` | 631.51 / 949.68 | 833.82 / 1286.52 |
| `RunPodSandbox` 内的 CNI ADD 窗口 | 19.70 / 101.60 | 22.71 / 155.38 |
| 末次 CNI ADD 完成到 `RunPodSandbox` 返回 | 512.49 / 814.24 | 696.09 / 984.28 |
| Sandbox 返回到占位容器进入运行态 | 346.10 / 654.60 | 579.52 / 1239.79 |
| Sandbox 返回到节点写入 Redis 注册日志 | 385.98 / 714.61 | 52.68 / 231.36 |
| 占位容器运行到节点写入 Redis 注册日志 | 31.19 / 118.49 | −525.71 / −196.35 |

CNI 耗时定义为捕获到的首个插件启动到最后一个插件结束的墙钟时间（多个插件可能并发重叠）。各独立阶段的百分位数对应不同请求排名，且嵌套阶段存在时间重叠。基线路径中 `RunPodSandbox` 内部最大的区间是 CNI ADD 完成之后的运行时工作。

CRI 在网络与 pause 进程启动后即报告基础设施沙箱就绪。旧版工作节点会继续等待 kubelet 创建并启动占位容器、探测其 IP 后再发布槽位；新版工作节点在核验精确预留、沙箱身份、Pod UID、IP 地址与网络命名空间后即可由独立驱动直接启动目标客体。全部 120 个带埋点冷预留均在占位容器启动前就已进入 Redis。预留未被使用时会在取消后清除，工作节点随后仍可将完全启动的 Pod 发现并纳入共享池；原生检查点路径则会按需基于 ID 与 UID 绑定正在运行的占位容器。在埋点捕获轮次中，Carrier 就绪 p95 从 1698.81 降至 1484.47 ms，首条命令 p95 从 2014.10 变为 2198.50 ms。

500m CPU 试验降低了 CFS 限流与埋点中测得的 CNI 后耗时区间，但其常规路径端到端初始 p95 基本无变化（2647.73 → 2646.71 ms），故该改动已回滚，专用集群上的临时 500m Carrier 也已调回 50m。最终版本上探测到的三个客体均具有 Carrier `cpu.max=5000 100000`，并独立强制实施了 200m 客体 CPU 与 64 MiB 内存限制。

最终对比测试使用相同的工作节点与原生 CNI 二进制，按“对照、优化、优化、对照、对照、优化”的交替顺序执行，两组均完成 120/120 次零空闲请求。合并后 **Carrier 就绪 p95 从 1881.94 降至 1506.87 ms（下降 19.9%）**，合并后 **首条命令 p95 从 2557.65 降至 2215.65 ms（下降 13.4%）**。三轮优化组测得的就绪 p95 分别为 1320.15、1602.85 与 1281.79 ms，对应的首条命令 p95 分别为 2067.45、2340.96 与 2143.37 ms。

优化后的部署通过了 Go 竞态与 Rust 测试、`go vet`、Linux 构建、真实 PostgreSQL/Redis 集成测试、Kind 端到端与生命周期重放、MinIO 物理 GC 以及包含 1 GiB 跨节点校验和在内的节点恢复测试。冷放置故障用例验证了等待中取消、在原替换 Pod 上执行幂等重试，以及立即触发原生挂起后再恢复并成功执行命令。两个工作节点均处于 Ready，剩余全部 29 个 Carrier Pod 均保持 50m CPU 上限。

如需离线分析，可运行 `python3 hack/measure-kind-carrier.py --directory tmp/recovery-kind/cold-phase --capture phase3-before --output tmp/recovery-kind/cold-phase/phase3-before-timelines.json`；分析网络确认路径数据时，将两处参数中的 `phase3-before` 替换为 `phase3-network`。原始日志、CRI 事件流、CNI 耗时及带时间戳的节点注册日志均与基准测试 JSON 文件存放在同一目录下。

### 历史里程碑实测数据

| 里程碑 | 完成度 | 摘要 | 已验证内容 | 遗留待办 |
| :--- | :---: | :--- | :--- | :--- |
| **M0：基础骨架、协议与链路追踪** | **100%** | 已完成 | Go（`-race`）与 Rust 工作区测试通过；`ktctl trace` 可聚合跨语言瀑布图。 | 无 |
| **M1：单节点快照与极速克隆** | **100%** | 已闭环 | Kind + gVisor 克隆耗时 **23.7ms–48ms**；用户进程以 uid 1000 运行；`/v1/pty` 为 WebSocket 终端。 | 出向网络白名单延后 |
| **M2：控制面与自动唤醒** | **100%** | 已完成 | 在 Kind 上验证了 Postgres 咨询选主锁以及 `kt:inflight` 空闲豁免机制。 | 无 |
| **M3：跨节点 ArenaFS、P2P 与预取** | **95%** | 使用独立 MinIO；视图保留至沙箱释放。 | 1GB 随机数据在恢复前后的 SHA-256 均为 `2bd667fa429401ad3eba5c13e372b44aba3f7ac5c1ad7ee423d0d7cf8c0e9121`；515/515 个分片全部落盘至目标节点。 | 首条指令耗时仍高于 400ms 目标 |
| **M4：冷回退、GC 与基准套件** | **90%** | 冷回退、物理 GC 与节点归属权对账已就绪 | 不兼容硬件支持可选的独立纯文件系统路径；CRI overlay 仍待完善。 | 多租户 nftables 与 GPU 仍处于延后状态 |

---

## 1. 里程碑依赖图

```mermaid
flowchart TB
    subgraph m0 ["M0：基础骨架与链路追踪 - 100%"]
        M0_1["M0.1 Go + Rust 工作区"]
        M0_2["M0.2 跨语言契约与 CAS Range 存储"]
        M0_3["M0.3 OpenTelemetry + FlightRecorder + ktctl trace"]
        M0_1 --> M0_2 --> M0_3
    end

    subgraph m1 ["M1：单节点克隆 - 100%"]
        M1_1["M1.1 沙箱内 ktd"]
        M1_2["M1.2 OCI 包装器 kontinue-runsc"]
        M1_3["M1.3 kontinue-cri-shim"]
        M1_4["M1.4 kontinued：GVisor 驱动 + L1 tmpfs"]
        M1_1 --> M1_4
        M1_2 --> M1_4
        M1_3 --> M1_4
    end

    subgraph m2 ["M2：控制面与网关 - 100%"]
        M2_1["M2.1 Postgres 与 Redis Lua"]
        M2_2["M2.2 Rust 2MiB BLAKE3 分片器"]
        M2_3["M2.3 kontinue-apiserver：Best-of-K、池补齐、分叉"]
        M2_4["M2.4 kontinue-gateway：主机名路由 + singleflight 自动唤醒"]
        M2_1 --> M2_3
        M2_2 --> M2_3
        M2_3 --> M2_4
    end

    subgraph m3 ["M3：跨节点缺页与 P2P - 95%"]
        M3_1["M3.1 Arena P2P gRPC"]
        M3_2["M3.2 ArenaFS FUSE 虚拟 pages.img"]
        M3_3["M3.3 热点页记录与预取器"]
        M3_1 --> M3_2 --> M3_3
    end

    subgraph m4 ["M4：生产级加固 - 90%"]
        M4_1["M4.1 预热池为空时的冷 Carrier 回退"]
        M4_2["M4.2 物理 CAS 引用计数 GC 与节点归属权恢复"]
        M4_3["M4.3 Kubernetes 清单、Kind 生命周期与溢出基准测试"]
        M4_1 --> M4_3
        M4_2 --> M4_3
    end

    m0 --> m1 --> m2 --> m3 --> m4
```

---

## 2. 各阶段实际交付内容

### M0：基础架构、契约与链路追踪（100%）

- [x] **M0.1 工作区与构建。** 完成 `go.mod`、`Cargo.toml`、`Makefile`、`.dockerignore` 与 `docs/DEVELOPMENT_STANDARDS.md`。
- [x] **M0.2 共享协议。** 完成 `pkg/protocol`（`constants.go`、`manifest.go`、`ktd.go`、`rpc.go`）及 JSON 兼容的 Rust crate `crates/kt-protocol`（包含与 Go 一致的 base64 `[]byte` 编码）。
- [x] **M0.3 内容寻址存储。** 实现支持 `Range: bytes=start-end` 的 `LocalFSBackend` 与 `HTTPObjectStoreBackend`，由 `pkg/storage/cas_test.go` 覆盖测试。
- [x] **M0.4 链路追踪。** 在 HTTP、gRPC 与子进程环境变量中传递 W3C `traceparent`；响应返回 `X-Trace-ID`；Go 与 Rust 在 `/debug/traces` 提供环形缓冲区 `FlightRecorder`；`ktctl trace` 聚合瀑布图。

### M1：单节点快照与 Carrier 克隆（100%）

- [x] **M1.1 `ktd`。** 约 1.0MB 的静态 Linux 二进制，无 GC 线程。`/internal/freeze` 拦截新进程、调用 `sync()` 并冻结 cgroup；`/internal/init` 支持 `Expect: 100-continue`、校验 `ExecutionID` 栅栏、将引导令牌轮换为访问令牌、注入环境变量、混入 `/dev/urandom` 并重写 `machine-id`；`/v1/process/exec` 支持前台与后台进程，并修复了 240 并发 exec 下的 PID-1 `waitpid(-1)` `ECHILD` 竞态；`/v1/files` 支持文件读写。
  - [x] 冻结流程通过 `/proc/net/tcp` inode 查找外部 TCP 套接字，借助 `pidfd_getfd` 复制文件描述符并调用 `shutdown`。gVisor 对 netlink `SOCK_DIAG` 返回 `EPROTONOSUPPORT`，对直接打开 `/proc/pid/fd` 返回 `ENXIO`；沙箱进程需要 `CAP_SYS_PTRACE` 以执行 `pidfd_getfd`，并在用户进程启动前丢弃该能力。
  - [x] `/v1/pty` 通过 `GET` 配合 `Upgrade: websocket` 并调用 `openpty` 实现，数据帧承载终端字节流。Kind 集群经网关测试已成功收到 `pty-ok`。
- [x] **M1.2 `kontinue-runsc`。** 注入 `--platform=systrap --overlay2=root:self --network=host`，使恢复后的沙箱接管 Carrier Pod 的 CNI 网络命名空间及其 IP；`create` 剥离 `dev.gvisor.*` 与 `kontinue.sh/*` 注解以通过 `validateRestoreSpec`；恢复调用改写为 `--background=true --direct-io=off`；后台分离执行的 `runsc wait --restore` 负责上报完成状态且不卸载 ArenaFS 视图。
- [x] **M1.3 `kontinue-cri-shim`。** 作为宿主机 systemd 守护进程运行，代理常规 CRI 调用、将 Kubelet `CheckpointContainer` 转发至 `kontinued`，并维护占位容器到活跃容器的映射，防止容器切换时 Kubelet PLEG 误杀沙箱。
- [x] **M1.4 `kontinued`。** `GVisorSandboxDriver` 使用 `ctr images mount` 缓存只读基础 rootfs 并采用独立文件句柄防止 `runsc-sandbox` 继承阻塞管道；`CarrierPodWatcher` 发现就绪 Carrier Pod 及其 CNI 网络命名空间；L1 为基于 tmpfs 的硬链接池。
- [x] **实测结果：** 在 Kind v1.37.0 与 gVisor `release-20261116.0` 上，1 对 N 克隆耗时 **23.7ms–48ms**，远低于 200ms 目标。

### M2：数据库控制面、增量挂起与网关（100%）

- [x] **M2.1 存储层。** 通过 `pgxpool` 访问 Postgres 管理模板、快照与沙箱；通过 Redis Lua 实现空闲槽位 `SPOP`、`kt:carrier:used:*` 维护以及 `kt:route:{id}` 上的执行代数/槽位栅栏；PostgreSQL 会话级锁串行化生命周期流转；内存存储实现了完全一致的契约。`MetadataStore.TryLeader` 使用 `pg_try_advisory_lock` 确保全局仅有一个补齐器与一个驱逐器运行。
- [x] **M2.2 分片器。** `kontinue-arena-helper` 流式扫描 2MiB 分片、跳过对齐的全零页、使用 SIMD BLAKE3 计算哈希并复用父快照哈希；Go 侧 `arena.Manager` 亦支持同等的差分计算与上传回退逻辑。
- [x] **M2.3 API Server。** 提供带 `Idempotency-Key` 的生命周期 REST API；基于内存余量与硬件指纹进行 Best-of-K 调度放置（附带随机抖动避免等优节点惊群）；内置针对 v1.30–v1.37 检查点 API 的 Kubelet HTTPS 客户端；支持在线分叉与空闲清扫器；生命周期释放会针对旧分配重试带 Pod UID 栅栏保护的 Carrier 删除；网关在 `kt:admissions:{id}` 中记录请求租约，清扫器在 `Inflight > 0` 时跳过挂起。
- [x] **M2.4 网关。** 支持 `<port>-<sandbox-id>.<domain>` 与 `X-Kontinue-Sandbox-ID` 路由；外部访问 `/internal/*` 返回 404；`singleflight.Group` 合并并发唤醒请求。已通过该路径成功唤醒处于挂起态的内存驻留 Python 服务。

### M3：跨节点 ArenaFS、P2P 与热点页预取（95%）

- [x] **M3.1 P2P。** `NodeArenaP2PService` 提供 `GetManifest`、`GetChunk` 与 `StreamChunks`。恢复节点优先读取源节点内存或 NVMe，未命中再回退至远程 CAS；由 `internal/node/arena/arena_test.go` 覆盖测试。
- [x] **M3.2 ArenaFS。** 基于 `go-fuse/v2` 暴露只读虚拟 `pages.img`；利用位图与 `singleflight` 拉取缺失的 2MiB 分片。`wait --restore` 不卸载视图，视图保留至 `ReleaseSlot` 以确保客体后续读取仍能触发缺页加载。
  - [x] 在 Kind 上将 `CAS_HTTP_URL` 指向专用 MinIO，删除本地分片文件并将源节点下线后，1GB 随机缓冲区恢复后的 SHA-256 仍一致为 `2bd667fa429401ad3eba5c13e372b44aba3f7ac5c1ad7ee423d0d7cf8c0e9121`；全部 515 个分片均已到达目标节点，恢复 API 在 0.40s 内返回。
- [x] **M3.3 热点页。** 已实现 `StartHotPagePrefetcher` 与 `RecordedHotPages`；`HotPageIndices` 记录 `pages.img` 的真实读取顺序，在释放 L3 视图时落盘记录（早期某次 Kind 追踪起始序列为 `0, 1, 2, 3, 4, 26, 14, 16`）。

### M4：冷回退、GC 与集群套件（90%）

- [x] **M4.1 冷 Carrier 回退。** 当 Redis 中无空闲槽位时，API 将新的 Carrier Pod 绑定至兼容工作节点，发现流程将就绪 Pod 分配给等待中的生命周期；监听器结合 CRI start 事件与 100 ms 轮询兜底；Carrier 镜像启动 `pause`。当前实测结果见前文“冷 Carrier 突发压测跟进”。
- [x] **M4.2 GC 与自愈。** 删除 Postgres 元数据后，`RunEvictionAndGCSweep` 根据剩余清单构建存活 BLAKE3 集合并删除未引用的 CAS 对象。节点守护进程启动时会将日志中的每个归属者依次对照 CRI、runsc、客体及恢复视图校验，确认无误后再恢复路由。详见 [恢复证据](NODE_RECOVERY.zh.md)。
- [x] **M4.3 清单与基准工具。** 交付 `deploy/00` 至 `deploy/05`、`hack/deploy-kind.sh`、`hack/e2e-kind-test.sh`、`examples/demo_lifecycle.py` 以及 `hack/benchmark_overflow.py`（支持 `overflow`、`warm-only`、`sustained-qps` 模式，并输出包含 QPS、Span 汇总与 Carrier RSS 的 JSON 报告）。
- [ ] **M4 之后：** 基于 Carrier 网络命名空间的按沙箱 `nftables` 出向白名单；GPU `cuda-checkpoint`。

---

## 3. 已知缺陷、未完成代码与后续路径（2026-11-20）

已打通主链路：模板烘焙、内存克隆、exec、文件读写、挂起、恢复、分叉、网关 singleflight 自动唤醒以及链路追踪。预热池创建约 90ms；用户代码以 uid 1000 运行。

### 3.1 已确认缺陷

| 缺陷 | 实证 | 状态 |
| :--- | :--- | :--- |
| 预热池耗尽后创建耗时约 1.3–3.5s | Kind 溢出基准测试；耗时主要在 Kubelet 与 CNI | 已知限制，暂未排期 |
| 沙箱内可连通宿主机 Kubernetes API | 实测可建立至 `192.168.97.4:6443` 的连接 | 延后至网络隔离阶段解决 |
| 规格变更后旧模板失效 | OCI 参数或 capability 变化会导致 `validateRestoreSpec` 失败 | 规格变更后需重新烘焙模板 |

### 3.2 未完成代码

- API 上仍保留 `AllowFilesystemOnlyFallback` 字段，但调度放置已不再采用纯磁盘恢复路径。
- 创建前尚未校验 Carrier 镜像是否已预先拉取到工作节点上。
- 冷 Carrier 发现结合了 CRI start 事件与周期性检查以兜底遗漏事件。
- 1GB 随机缓冲区恢复前后摘要一致，且全部 515 个分片均到达目标节点。视图在沙箱释放时卸载，关闭时同步清理视图目录与暂存目录；ArenaFS 服务进程意外中断会导致对应分配在守护进程重启后处于隔离状态。

不在当前支持范围内：CRI 兼容的异构纯文件系统恢复、`hostNetwork` Carrier 以及 GPU 快照。独立 gVisor 驱动支持可选的 rootfs 回退路径；网络出向白名单仍在等待实现。

### 3.3 已验证路径（2026-11-20 于 Kind 验证）

1. **真实资源限制：** 创建接口接受 `cpuMillis` 与 `memoryBytes`。`runsc` 启动后，宿主机 cgroup v2 目录 `/sys/fs/cgroup/kontinue/<container>/` 会写入 `cpu.max` 与 `memory.max`。这些数值不写入 OCI spec，也不会修改 Carrier Pod。调度放置会拒绝超过节点 80% 内存或 `nproc` 的请求。64MiB 与 200 millicpu 的沙箱实际写入 `memory.max=67108864` 与 `cpu.max=20000 100000`；1TB 内存请求被直接拒绝。
2. **沙箱内无伪 root 权限：** 执行 `exec` 前，用户进程会丢弃 `DAC_OVERRIDE`、`KILL`、`NET_RAW`、`SYS_CHROOT` 与 `MKNOD`。Seccomp 拒绝携带 `CLONE_NEWUSER` 标志的 `unshare` 与 `clone`；若内核支持 seccomp user notification，`ktd` 还会检查 `clone3` 标志。在 Kind 上执行 `unshare --user` 返回 `Operation not permitted`；`CapBnd=0000000020000419`（仅保留 `CHOWN`、`FOWNER`、`FSETID`、`NET_BIND_SERVICE`、`AUDIT_WRITE`）；`/etc/shadow` 不可读；Python 多线程仍可正常启动。
3. **交互式终端：** `GET /v1/pty` 完成 WebSocket 握手并调用 `openpty`，网关透传连接升级。Kind 上实测返回 `101` 且命令输出 `pty-ok`。
4. **跨节点恢复：** `CAS_HTTP_URL` 指向集群内 MinIO。ArenaFS 视图在 `runsc wait --restore` 后保持挂载，直到沙箱释放时才销毁，确保后续读取仍可从 MinIO 拉取内存页。对 1GB 随机缓冲区计算校验和后删除本地分片并下线源节点，同一进程再次计算哈希仍得到 `2bd667fa429401ad3eba5c13e372b44aba3f7ac5c1ad7ee423d0d7cf8c0e9121`，全部 515 个分片均到达目标节点，恢复 API 在 0.40s 内返回。
5. **网络隔离：** 基于 Carrier 网络命名空间的出向白名单，尚未启动。
6. **冷启动：** 仅当预热池耗尽成为实际痛点时才优化；核心抓手是预热沙箱池，而非继续微调 Kubelet 参数。

## 4. Kubelet 沙箱冷启动路径（暂未排期）

冷创建链路为 `API Create → kubelet sync → RunPodSandbox → CNI ADD → pause → watcher 写入 Redis`。在 Kind 上主要耗时集中在 kubelet sync 与 `RunPodSandbox`，而非 pause 进程本身。常规配置微调通常仅能节省 10–30%；要实现数量级跃升，需要引入预热沙箱池或跳过 `RunPodSandbox` 的路径。

| 优先级 | 优化项 | 状态 |
| :--- | :--- | :--- |
| 短期 | 禁用 Carrier 的 `AutomountServiceAccountToken` | 已完成 |
| 短期 | 当节点上不存在 Carrier 镜像时拒绝冷拉取 | 待办 |
| 短期 | 基于 CRI start 事件触发 Carrier 发现 | 已完成（带轮询兜底） |
| 短期 | 限制单节点并发在途冷创建数 | 部分完成（`createSem=8`） |
| 中期 | 维护本地预热 PodSandbox 池以供冷创建直接认领 | 待办 |
| 中期 | 根据近期创建 QPS 动态抬高空闲池水位线 | 待办 |
| 长期 | 不经由 Kubelet 创建的独立网络命名空间池，配合专用检查点入口 | 待办 |
| 不采纳 | `hostNetwork` Carrier（会破坏每沙箱独立 netns 的隔离前提） | 已拒绝 |

Cilium 并未显著改变冷创建 p50（约 1.5s），但改善了冷唤醒表现（p50 约 680ms）。

## 5. E2B 能力差距优先级决策（2026-11-21）

以下优先级决策明确了当前的交付顺序。P0 安全项记录在案供后续安全专题跟进，不阻塞下一轮实现周期。

### 延后的 P0 安全工作

- 按沙箱粒度的出向白名单与拒绝规则，包括阻断对宿主机节点 Kubernetes API 的访问。
- 客体外部的密钥托管与短生命周期工作负载身份凭证。
- 安全边界架构决策：明确是由 gVisor 与 Carrier Pod 隔离进一步演进至单沙箱微虚拟机（microVM）边界，还是正式界定并文档化当前支持的威胁模型。

### P1 实现范围

- 流式输出命令 stdout 与 stderr、保留后台进程输出，并补充进程终止与日志查询能力。
- 补充沙箱列表、分页、过滤、元数据、connect 连接、超时更新、显式快照以及纯文件系统恢复模式。
- 返回分叉（Fork）中每个子沙箱的独立结果，并支持按子沙箱粒度的生命周期配置。
- 扩展文件系统 API，支持目录操作、流式传输、文件元数据、文件变更监听（watch）以及签名上传/下载 URL。
- 新增可独立于沙箱生命周期存活并可挂载至后续执行的持久化卷（Persistent Volumes）。

### P2 产品范围

- 新增模板 CLI 与 SDK 工作流、构建日志、版本标签、构建历史及模板生命周期管理。
- 提供具备强类型错误、自动重试与连接辅助能力的 Python 与 TypeScript SDK。
- 补充面向用户的沙箱监控指标、日志、生命周期事件、Webhook 及仪表盘集成。
- 评估 Code Interpreter、Desktop、SSH、云存储桶挂载及其他高阶 Agent 场景。

## 6. 实现状态（2026-11-21）

研发严格按上述交付顺序推进：三项 P0 保持延后，优先交付了 P1，随后完成了 P2 基础能力。

### 已交付 P1

- [x] `ktd` 保留后台进程 stdout 与 stderr，暴露进程日志查询，支持进程终止，并提供 NDJSON 格式的进程日志流式输出。
- [x] 客体文件系统 API 支持 stat、目录列表、mkdir、remove、rename、原始流式读写以及基于轮询的变更监听。
- [x] API 支持沙箱列表（含分页、状态与模板过滤）、元数据管理、connect、超时更新、显式持久化快照、快照恢复、生命周期事件以及沙箱日志查询。
- [x] Fork 请求支持按子沙箱指定 ID、环境变量、元数据、超时、资源配额与挂载卷配置；当批次部分成功时，响应返回每个子沙箱独立的成功或错误记录。
- [x] 持久化卷已获得 API 与元数据存储支持，在沙箱删除后依然留存，并可通过 gVisor 或 CRI 运行时挂载接入。
- [x] 启用该选项后，指纹不兼容的恢复可使用纯文件系统 rootfs 路径；独立 gVisor 驱动会组合基础 rootfs 与解包的上层目录。

### 已交付 P2 基础能力

- [x] Go、Python 与 TypeScript 客户端均包含强类型生命周期模型、API 错误、重试机制、模板操作、卷操作、签名文件 URL、Webhook 管理及沙箱连接辅助方法。
- [x] 公开 SDK 暴露兼容 E2B 形态的资源入口：Python 与 TypeScript 中均提供了 `Sandbox.create`、`Sandbox.connect`、`sandbox.commands`、`sandbox.files`、生命周期辅助方法、后台命令句柄以及显式的 `E2B` 客户端；Go 保留了现有的扁平客户端，同时通过 `NewE2B` 与 `Client.Sandboxes` 提供同等的资源操作能力。
- [x] 三大 SDK 均暴露交互式 WebSocket PTY 会话，支持输入、窗口大小调整（resize）、终止（kill）、输出回调、就绪事件、自然退出码以及跨进程 `connect(pid)` 重连；浏览器客户端使用 `kontinue-auth` 子协议，使网关无需自定义 WebSocket 请求头即可完成鉴权。
- [x] `ktctl` 新增模板创建、列表、查看、重建、构建历史、日志、标签、删除以及沙箱列表、连接、快照、签名文件 URL 和仪表盘摘要命令。
- [x] 对外暴露了 Prometheus 指标、生命周期事件响应、客体进程日志查询、签名文件传输 URL、持久化模板构建日志与历史、带重试的 HMAC 签名 Webhook 投递以及租户作用域的 `/v1/dashboard` 摘要接口。

### 后续遗留事项

- CRI 纯文件系统恢复当前直接从基础镜像启动，尚不具备独立 gVisor 的 rootfs overlay 能力；需先为该驱动补齐 CRI 兼容的 overlay 实现后方可启用。
- 跨节点场景下的卷持久性取决于所配置的工作节点卷根目录是否由共享或副本存储提供支撑。
- 签名文件 URL 校验在配置了 `KONTINUE_FILE_URL_SECRET` 时启用；多副本部署下，各 API 副本需配置相同的密钥，才能使一个副本签发的 URL 在另一副本上验证通过。
- Webhook 投递为异步执行并支持三次重试；注册信息与密钥持久化在 PostgreSQL 中，但正在投递中的任务在 API 进程崩溃丢失后不会恢复续传。
- 快照归属权连同租户一并持久化，使源沙箱被删除后快照依然可被寻址；既有数据库在 schema 初始化期间会为历史数据赋予 `local` 默认租户列。
- Rust 工作区编译与测试通过 Docker Rust 工具链执行；当前工作区中 Go 测试、Go vet、Python 语法编译检查、TypeScript 类型检查与 diff 检查均已通过。

### 产品场景评估

| 场景 | 现有能力路径 | 产品决策 |
| :--- | :--- | :--- |
| Code Interpreter | `ktd` exec、保留进程日志、文件系统流式传输、签名文件 URL、快照、Fork 与持久化卷 | 可作为首个高阶集成场景落地；后续再补充特定语言辅助库与产物约定。 |
| Desktop | 已具备 PTY 与应用端口转发，但缺少帧缓冲、输入设备与桌面会话生命周期 | 需要独立的桌面运行时以及浏览器或 VNC 集成。 |
| SSH | 已通过网关提供 PTY 与命令执行能力，但缺少 SSH 服务端与密钥生命周期管理 | 在设计好 SSH 身份管理体系前，继续以网关鉴权作为官方支持路径。 |
| 云存储桶挂载 | 已具备持久化卷与签名文件传输，但缺少 S3 或对象存储挂载适配器 | 需要带有租户凭证管理能力的工作节点侧挂载或同步组件。 |
