# Kubernetes 运维指南

[项目首页](../README.zh.md) · [安装指南](../deploy/production/README.md) · [English](OPERATIONS.md)

## 开发版本部署

控制面、工作节点、运行时和 SDK 请使用同一版本。首次初始化空数据库时，PostgreSQL 会记录表结构文件的摘要。摘要不匹配时需要使用新的数据库，服务启动时不会迁移或清空已有数据。如果还需要旧快照，请保留原部署及其存储。新部署应使用独立的 Redis、对象存储和节点数据目录。

## 工作节点维护

用 `kubectl cordon <node>` 停止向节点分配新沙箱和创建新 Carrier Pod。已有客体可以继续提供服务和创建检查点。请求重试时，先前已分配的生命周期操作仍在原节点完成。要迁移客体，先挂起，再在兼容且可调度的节点上恢复。维护完成后运行 `kubectl uncordon <node>`。

调度器读取 Kubernetes Node 对象，检查 Ready 状态、删除时间戳和污点。随项目提供的 Carrier 容忍 `dedicated=kontinue-sandbox:NoSchedule`。所有工作节点都不可用时，API 返回 HTTP 503，协调器稍后重试待创建的沙箱。

### 盘点工作节点的 Arena

在工作节点上运行同版本的 `ktctl arena-usage`。它只读扫描本机目录，默认根目录为 `/var/lib/kontinue-arena`，要求存在真实的 `cas` 和 `views` 子目录。按当前节点的存储预算调整以下示例。

```sh
ktctl arena-usage --root /var/lib/kontinue-arena --max-bytes 10737418240 --max-inodes 100000 --sample 5
```

JSON 按下载页、自产分片、快照、视图、捕获暂存、所有权记录、释放回执、基础镜像和其他文件分类。每类分别统计实际分配字节、普通文件逻辑字节和 inode 数（含目录）。不跟随符号链接，同一硬链接 inode 只计入首次遇到的类别。扫描跳过其他设备上的挂载，`skippedMounts` 非零时总量只覆盖已扫描部分。扫描期间文件可能变化，遇到遍历错误请在节点空闲后重试。

任一非零预算被超出时，命令先输出 `overBudget: true` 再以非零状态退出。默认不设预算。`cacheCandidates` 统计下载页，`captureCandidates` 统计自产分片。两者都要求路径规范、大小有效、无其他硬链接。`emptyCaptureShards` 统计自产分片根目录下以四位小写十六进制命名的空目录。若有视图、未完成的所有权记录、捕获暂存或跳过的挂载，估算归零。`--sample` 默认 0，最多在 `sample` 和 `captureSample` 中各列出 100 条相对路径。这个估算无法证明远端副本可读，不能据此手工删除文件。命令不会回收数据或改变调度。

### 按 Arena 容量暂停新分配

先在代表性负载下用上面的命令观察用量，再为每个工作节点预留并发写入、检查点发布、日志和其他进程的空间。配置 `kontinued` 的 `--arena-max-bytes` 和 `--arena-max-inodes`，或使用以下 Helm 示例。两项均默认为 0，分别表示关闭对应限制。启用后需使用默认的 `/var/lib/kontinue-arena/cas` 和 `/var/lib/kontinue-arena/views`，参数只给工作节点守护进程。

```yaml
worker:
  arenaMaxBytes: 10737418240
  arenaMaxInodes: 100000
```

节点每 15 秒扫描一次。任一启用的上限被超出、首次扫描尚未完成、扫描失败或有效测量超过 45 秒，节点就会在心跳中报告 `arenaPressure=true`。心跳每 5 秒发布一次。扫描跳过视图下的虚拟挂载，其他跨设备挂载会使盘点不完整并暂停分配。它控制新任务的准入，采样间隔和已接收的并发写入都可能让占用超过设定值。

- 调度优先选择其他兼容节点，暂停向超限节点补充空闲 Carrier、构建预备客体和广播预热。预留槽位和登记冷启动请求时，目录服务会再次检查心跳。若没有可用节点，API 返回 HTTP 503 和 `capacity_unavailable`。保留原幂等键重试。已预留槽位、已提交的专用 Pod、运行中命令、检查点和清理仍可继续。
- 超限且没有活跃视图、所有权声明、捕获暂存或跳过的挂载时，每轮最多检查 16 个下载页。回收前完整读取远端对象，核对长度和 BLAKE3，确认持久性并复查本地使用状态。在缓存写锁内再次核对文件身份和链接数。远端缺失或损坏的页会保留并跳过，后续扫描会继续检查其他页。进程重启时重新盘点即可。
- 本轮未回收到下载页时，空闲节点会优先清理最多 16 个分片空目录，或检查 Arena 根目录下 `cas/cas/chunks/` 中最多 16 个自产分片。确认本地内容正确、远端长度和摘要一致且持久化成功后，才能删除本地副本。HTTP 后端依赖对象存储对已提交对象的持久性保证。后续恢复可能需要读取对象存储。回收中断留下的空目录可在下次超限时清理。
- 远端 GET 返回 404 时，节点保留自产分片，通过心跳上报待核对的哈希。即使远端没有待删快照，API 也会锁定快照集合，确认没有待发布快照，逐份核对所有租户存活快照的清单与元数据。API 通过控制 RPC 只返回没有存活引用的哈希。核对未完成或回传失败时保留分片。
- 核对结果从节点发起请求起一分钟内有效，仅限本机本批文件使用一次。节点还需再次确认远端返回 404、本地内容正确、文件身份未变、节点仍然超限且没有活动属主。开始捕获、恢复检查点、准备恢复视图或重启节点都会让原请求失效。网络故障、内容损坏均不能证明远端对象已删除。
- 任一预算开启后，即使还没超限，节点也会分批上报本地快照目录和释放记录，每批最多 16 个目录、128 条记录。API 通过控制 RPC 返回允许清理的子集。确认从提议发起起一分钟内仅能使用一次，节点重启后失效。两个预算都关闭时保留这些文件。
- 节点有常驻沙箱时也能清理无关文件。每份落盘的认领记录都要与已确认的运行实例一致。节点核对视图路径、设备号、inode 和挂载类型，跳过 ArenaFS 挂载内的虚拟文件。存在未知视图、写入中的认领记录、捕获暂存或待确认的实例时，推迟回收。外部查询完成后再次核对属主，保护活跃 Pod UID、对应的释放回执、检查点结果，以及待处理检查点的目标和父快照。按预算回收下载页和自产分片仍需节点空闲。
- 快照必须在原数据库中有已发布的永久名称占用记录，且快照行已删除。发布事务会同时写入快照行并标记名称已发布。未知名称、待发布快照、存活快照和等待远端回收的旧版本均保留。节点还要确认远端清单已不存在，校验本地清单并复查文件身份。只删除已知文件，最后删除清单和空目录。清理中断后可从剩余文件继续。
- 释放回执和 Pod 退役记录至少保留两分钟。API 检查 Carrier 命名空间中的所有 Pod，包括终止中的 Pod，并核对所有租户的当前槽位、待激活分配和模板构建记录。即使 Pod 已消失，仍可能用于重试的回执也会保留。节点还会查询 CRI 中包括未就绪实例在内的完整列表，删除前再次核对属主和文件身份。迟到的激活请求仍须通过原 Carrier 身份校验。缺少 UID、属主不明、查询失败、有硬链接或内容损坏时保留相关记录。API 侧的沙箱删除回执仍独立保留 24 小时。
- 保持节点磁盘与原元数据库、Carrier 命名空间和对象存储配套使用，全局核对依赖完整的快照记录。基础镜像和未知文件继续保留。原有的低空间应急回收独立运行。持续繁忙或受保护数据本身超限时，节点可能一直暂停接单。请检查盘点和对象存储，必要时扩容或迁移工作负载。用量回到预算内并发布新心跳后自动恢复接单。

[长稳脚本](../benchmark/retention_soak.py)使用独立的 Kind 集群。先启用 Arena 预算，将对应架构的 Linux `ktctl` 放入每个工作节点的可执行路径，设置测试集群名 `CLUSTER_NAME`、租户凭据、API 和网关地址。集群中不要混跑其他沙箱。保持主机供电并避免休眠。

```sh
mkdir -p benchmark/reports
python3 benchmark/retention_soak.py --context "kind-${CLUSTER_NAME}" \
  --output "benchmark/reports/retention-$(date +%s).jsonl" \
  --seconds 86400 --interval 120 --concurrency 2 --hold 45 --drain 480
```

每轮从未固定到 L1 的模板创建两个沙箱，启动带随机标记的进程，挂起 45 秒后恢复，核对原进程标记和执行代次。删除沙箱并确认查询返回 404 后记录节点占用。若轮次耗时比间隔长 15 秒以上，或墙钟与单调时钟相差超过 15 秒，脚本重新计算连续时长，并保留此前缺口与失败。存在缺口、失败或清理超时都会以非零状态退出。删除模板和对应快照后，要求节点空闲、无跳过的挂载、快照目录为空且释放记录清零。下载页和自产分片另按压力回收。

[常驻沙箱回收测试](../benchmark/retention_busy.py)沿用上面的独立集群配置。等上次测试的快照清空后，保留一个沙箱，另外创建四轮、每轮两个短任务，逐个挂起、恢复、验证进程并删除。

```sh
mkdir -p benchmark/reports
python3 benchmark/retention_busy.py --context "kind-${CLUSTER_NAME}" \
  --output "benchmark/reports/busy-$(date +%s).jsonl" \
  --rounds 4 --concurrency 2 --drain 185
```

至少有一个成功任务与常驻沙箱同节点。脚本记录初始释放记录数，确认实际出现过退役目录和释放记录，再检查两者是否在常驻沙箱退出前清零。每次采样都会验证原模板、节点、执行代次和原 PID 的进程标记。185 秒是测试超时，实际回收时间受两分钟保护期和扫描周期影响。

**2026-12-19 常驻沙箱对照。** 两个 arm64 Kind 工作节点共享 12 核、11.7 GiB 虚拟机，每个节点预算为 192 MiB 和 4,200 个 inode。两版各保留一个常驻沙箱，四轮并发 2 的挂起、恢复、删除任务均为 8/8 成功，各有 4 个任务从常驻节点启动。以短任务清理完成为起点，约每 10 秒采样一次。`f941141` 在 185 秒后仍有 4 个退役快照目录和 28 条释放记录（含原有 12 条）。增加属主核对后，首次观察到目录清零为 30.5 秒，30 条释放记录（含原有 14 条）清零为 152.2 秒。常驻沙箱执行代次、原进程标记与存活模板均保持正常。本次短测未覆盖持续满载。

**2026-12-17 故障演练。** 独立双节点 arm64 Kind 使用每节点 1 GiB、60,000 inode 的预算。单节点超限时新沙箱转到另一节点。双节点超限时新请求收到 503，两个既有沙箱均可执行命令，同键重试返回原执行身份。释放占用后，原请求用同一键成功创建。另在 20 个 2 MiB 下载页上中断 MinIO 通信，超限期间全部保留。恢复连接后第一轮回收 16 个，重启该节点的 `kontinued` 后回收其余 4 个并恢复接单。自产分片、快照和释放记录的字节数与 inode 数保持一致。

**2026-12-17 自产分片演练。** 独立双工作节点 arm64 Kind 使用相同预算。存活模板和已删除快照在节点上留下 6 个有远端副本的分片和 3 个孤儿分片，实际分配 13,070,336 字节。两节点超限后，分多轮回收了全部 9 个本地文件和空目录，其中包括上轮遗留的 9 个空目录。快照文件和释放记录的数量、大小均未变化，远端对象的存在状态也未改变。源节点仍超限时，另一节点通过 `L3_ARENAFS` 恢复同一模板，交付 1 份校验通过的修复产物，清理错误为 0。解除压力后两节点均恢复接单。

另在临时存储桶中备份并校验存活模板的一个分片，移除对应远端对象，加入 20 个各 2 MiB 的无引用本地分片。在核对过程中重启源节点的 `kontinued`。节点随后回收了 20 个孤儿分片和 5 个有可靠远端副本的分片。仅存于本地且仍被引用的分片又经历一轮扫描，内容与备份逐字节一致。恢复并校验远端对象后，最后一个本地副本和空目录也被回收。移除模拟压力的文件后，节点恢复接单。

## Carrier 出站网络策略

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

分叉默认继承源沙箱的策略。在 `POST /v1/sandboxes/{id}/fork` 中设置 `children[].egressPolicy`，可以进一步收紧指定子沙箱的策略。显式快照保存源策略、执行代次和 Carrier 层级。源沙箱及其模板删除后，仍可按快照 ID 恢复。按快照 ID 恢复时，默认使用快照记录的 Carrier 层级，也可以在请求中指定层级。恢复请求省略策略时继承原策略，提供更宽的策略时取交集，`{"allow":[]}` 会阻止所有新建出站连接。沙箱和快照的响应都包含已保存的沙箱级规则。每份策略（含计算出的交集）允许的 allow 与 deny 条目合计最多 256 条，每条 allow 最多 64 个端口。

Go、Python 和 TypeScript SDK 均可在创建或分叉时传入策略。所有节点都缺少沙箱级策略支持时，受限请求返回 HTTP 503，并保留原 ID，等待可执行策略的节点。即使设置 `--require-egress-policy=false`，带沙箱级限制的请求仍须满足这个条件。

设置 `KONTINUE_TENANT_TOKEN` 后，可运行 `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` 验证整个生命周期。演练在单独的沙箱中启动回显服务，集群和租户策略需要放行到 Carrier 地址的 23841 和 23842 端口上的 TCP 和 UDP。在专用双节点集群中可加上 `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"`，临时封锁源节点的调度，在另一节点验证恢复结果。

API 默认启用 `--require-egress-policy=true`。它选择已声明支持 Carrier 出站策略的节点，并以资源所有者身份请求受策略保护的激活。所有节点都不满足条件时，新建沙箱或模板返回 HTTP 503。合适的节点注册后，处理流程沿用原 ID 继续。工作节点和 API 副本应使用同一发行版本。较早启动的沙箱可以通过挂起后恢复来应用策略。本地开发若需放开访问，可在 API 设置 `--require-egress-policy=false`，并省略节点策略文件。

独立 gVisor 驱动使用 host 网络模式，网络范围限定在 Carrier Pod 自己的网络命名空间内。启用 `KONTINUE_HOST_NSENTER=true` 时，节点守护进程需要访问宿主的 PID 命名空间，并使用带 nf_tables 和 conntrack 的 Linux 5.6 或更高版本。节点镜像提供 `ip`、`nft` 和 `nsenter`。守护进程核实 CRI 分配和 Pod IP 后，在启动期间固定使用该网络命名空间，支持 CNI 命名空间名称和 CRI 报告的沙箱 PID。上报出站策略能力前及之后的定期检查中，节点会在临时网络命名空间内安装测试过滤器。检查失败后，节点撤销就绪状态并停止接收受保护的沙箱，直到检查通过。可在装有 iproute2、util-linux、nftables 并具备 CAP_SYS_ADMIN、CAP_NET_ADMIN 的 Linux 主机上运行 `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` 验证过滤器。

## 租户认证与令牌轮换

通过 `--tenant-keys-file` 或 `KONTINUE_TENANT_KEYS_FILE`，让 API 读取挂载的 Secret 目录中的 `tenants.json`。每个租户对应一个非空的 bearer token 数组。轮换时先同时发布新旧令牌，确认每个 API 副本都接受新令牌，再切换客户端并移除旧令牌。每次完整提交文件，副本会跟随 kubelet 投射后的原子替换更新。文件缺失或无效时，API 拒绝租户请求，就绪检查失败，直至修复。本地开发如需明确关闭租户认证，可使用 `--allow-unauthenticated-tenants`。

## 运维人员查询链路

API、网关和工作节点通过 `GET /debug/traces` 提供运维链路查询。可设置专用 `KONTINUE_TRACE_TOKEN`，或用 `KONTINUE_TRACE_TOKENS_FILE` 指向挂载的 Secret 目录中的 JSON bearer token 数组，后者优先。未配置凭据时，端点返回 HTTP 404。令牌文件无效时，链路请求返回 503。运行时辅助进程通过节点本地的 Unix socket 上报 span。

轮换时同时发布新旧令牌，在每个服务实例上验证读取，切换链路查询客户端，然后移除旧令牌。在运行 `ktctl trace` 的机器上设置 `KONTINUE_TRACE_TOKEN`。运维访问可走 Kubernetes 端口转发或 HTTPS Ingress。

## Carrier 容量与延迟

使用上节的运维令牌抓取各 API 和节点服务的 `GET /debug/carrier-metrics`。CRI shim 仅在本地管理套接字提供相同路径。三个端点均返回 Prometheus 文本，请避免向租户暴露。

- API 按节点提供默认 tier 的空闲数 `kontinue_carrier_idle`、全部 tier 正在启动的备用 Pod 数 `kontinue_carrier_spares_starting` 和前台冷请求数 `kontinue_carrier_cold_requests`。多个副本读取同一份状态，按节点取最大值。冷请求包含预留成功到分配持久化之间的短暂交接，遗留意图在 45 秒后过期。
- 按分配方式汇总各 API 副本的 `kontinue_carrier_allocations_total` 增量。[分配路径](TEMPLATE_TO_SANDBOX.zh.md)说明了三种取值。计数发生在分配落库后、激活之前，进程恰好在此时退出可能漏计。
- `kontinue_carrier_refill_seconds` 记录补池主副本首次观察到缺口至再次观察到容量达标的时间。Redis 保存起点，主副本切换后仍可继续计时，最长保留一天。两次观察之间的短暂缺口可能漏计。
- 节点直方图 `kontinue_carrier_submit_to_publication_seconds` 记录提交 Pod 到首次发布槽位的耗时。请同步 API 和节点时钟。节点进程启动前已提交的 Pod 和负时间差不计入。
- shim 的 `kontinue_carrier_run_pod_sandbox_seconds` 和 `kontinue_carrier_run_pod_sandbox_failure_seconds` 分别记录 Carrier 的上游 CRI 调用成功和失败耗时。在 Kind 节点内可运行 `curl --unix-socket /run/kontinue/cri-shim-admin.sock http://localhost/debug/carrier-metrics`。

计算分位数时，先按 `le` 汇总各桶速率，再使用 `histogram_quantile`。进程重启会重置本地计数。请允许 Redis 在 `kt:pool:changed` 上发布和订阅消息，通知丢失时由周期巡检补偿。部署时同步更新 API、节点服务、Redis 目录格式和宿主机 shim。

### 按节点设置 Carrier 热池容量

升级 API 前，先安装 [SandboxPool CRD](../deploy/production/crds/kontinue.sh_sandboxpools.yaml) 并更新 [Carrier 管理角色](../deploy/00-namespace-rbac.yaml)。仅向负责容量管理的运维人员授予策略写权限。在 Carrier 所在命名空间应用[示例配置](../examples/sandboxpool.yaml) 后，每个匹配的工作节点会维持 8 个默认层级的空闲 Carrier。

主副本每 5 秒在 Carrier Pod 所在的命名空间读取策略。省略 `--carrier-namespace` 或将其设为空字符串时，两者都使用 `default`。

节点必须匹配选择器中的全部标签，省略选择器时匹配所有节点。多条策略命中时取最大目标值，该值已包含突发缓冲。未命中策略或未安装 CRD 时，目标值为 `--min-idle-slots` 加 `--idle-burst-buffer`。其他读取错误会暂停后台补池，直到策略刷新成功。策略缓存最多有效一个巡检周期。如果处理槽位事件时缓存过期，控制器会在刷新策略后重试未完成的节点。

目标设为 0 会同时停止周期补池和事件补池。调低目标后，已有 Pod 会随使用自然消耗。冷分配和放置策略不受影响。正在启动的备用 Pod 计入目标，空闲和前台激活时的并发上限仍然有效。提交备用 Pod 前，控制器会检查 Kubernetes 节点状态和工作节点心跳。

## 文件签名 URL 的密钥轮换

所有 API 副本须使用同一组签名密钥。设置 `KONTINUE_FILE_URL_KEYS_FILE` 指向挂载的 Secret 目录中的 JSON 字符串数组。第一把密钥为新 URL 签名，所有密钥都可用于验证上传与下载。文件缺失或无效时，签名文件传输、链接创建和就绪检查都会返回 HTTP 503。

为使已有链接在轮换中继续有效，先把当前密钥放在首位，以真实密钥发布 `["old", "new"]`。确认每个副本已收到更新，再发布 `["new", "old"]`。最后一个副本切换签名密钥后等待一小时，让旧链接过期，然后移除旧密钥。如果因密钥泄露而直接移除它，各副本收到更新后会立即拒绝相应签名的链接。

## 工作节点 RPC 身份

API Server、节点守护进程和宿主机 CRI shim 之间的节点 RPC 使用双向 TLS。在每个进程上，将 `NODE_RPC_CA_FILE`、`NODE_RPC_CERT_FILE` 和 `NODE_RPC_KEY_FILE` 指向挂载的 PEM 文件。用专用 RPC CA 签发三类身份，每张证书只包含一个 URI 类型的主题备用名称（SAN）。

| 组件 | URI SAN | 证书用途和权限 |
| --- | --- | --- |
| API Server | `spiffe://kontinue.internal/apiserver` | 客户端认证。管理槽位、准备检查点并读取结果。 |
| 工作节点 | `spiffe://kontinue.internal/worker/<node-name>` | 服务端和客户端认证。提供本节点 RPC，并从对等节点读取清单及分块。 |
| CRI shim | `spiffe://kontinue.internal/cri-shim/<node-name>` | 客户端认证。在本节点执行准备好的 kubelet 检查点操作。 |

节点进程和 shim 都使用 Kubernetes 节点名（`NODE_NAME` 或 `--node-id`）。节点证书还须包含对外 RPC 地址的 IP 或 DNS SAN。本地 shim 使用回环连接时，还需要 `127.0.0.1` 的 IP SAN。每个节点使用各自的工作节点密钥和 shim 密钥。客户端同时检查目标地址与预期节点身份。

服务在每次新握手时重新加载终端实体证书，长连接在五分钟后排空。更换 CA 时，先部署同时信任新旧 CA 的证书包，再更换证书。本地 Kind 清单和 shim 安装脚本为开发环境显式启用了 `--node-rpc-insecure=true`。

## 私有快照存储

在 API Server 和工作节点上设置 `CAS_HTTP_URL`，指向桶或前缀的 HTTPS URL，例如 `https://minio.example.internal/kontinue`。将 `CAS_S3_REGION` 设为桶所在区域，可为检查点、恢复和垃圾回收启用 S3 Signature Version 4。使用内部 CA 时，在 `CAS_CA_FILE` 挂载 PEM 证书包。网关无需访问对象存储桶。

AWS SDK 通过凭据缓存为每次请求获取签名凭据。可使用工作负载身份，或注入 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和临时凭据所需的 `AWS_SESSION_TOKEN`。工作节点需要读取和写入对象，API 需要读取和删除对象。授予限定范围的 `s3:ListBucket`，使不存在的键在存在性检查中返回 404。已有 HTTP 端点也可通过 `CAS_AUTH_TOKEN` 使用 bearer 认证。Kind 开发清单使用允许匿名访问的开发桶。

要轮换桶凭据，将 `CAS_S3_CREDENTIALS_FILE` 指向挂载的 Secret 目录中的文件，并设置 `CAS_S3_REGION`。文件是一个 JSON 对象，包含 `AccessKeyId`、`SecretAccessKey`，可选字段有 `SessionToken` 和 RFC 3339 格式的 `Expiration`。API、工作节点和 `ktctl` 在下一次签名请求时使用投射后的新文件。凭据缺失、无效或已过期时，请求在发送前失败。先发布完整凭据文件，确认副本和客户端均已切换，再撤销旧账户密钥。挂载整个目录，便于 Kubernetes 原子替换文件。

客户端可在 `POST /v1/sandboxes/{id}/snapshots` 中指定 `snapshotId`，以便重试同一次快照。运行中的执行实例重用自己的快照名称时，API 返回首次发布的快照。其他执行实例复用该名称或请求已退役名称时，API 返回 HTTP 409。更换 API 实例后，待完成的捕获会继续执行，发布前暂停受理该沙箱的挂起和分叉。垃圾回收后，PostgreSQL 仍为每次捕获保留一条快照名称占用记录。

从尚未支持快照名称占用的版本升级时，应先排空会生成检查点的请求，让在途捕获结束。待旧 API 副本停止后，再让新版副本向同一桶发布。已有快照记录仍可读取和恢复。

恢复 PostgreSQL 和存储桶后，可运行 `ktctl verify-snapshots`，读取并校验已恢复元数据引用的检查点文件和内存分块。跨集群演练还会验证客体进程内存、卷数据和已有凭据。[灾难恢复流程](./DISASTER_RECOVERY.md)

## SDK 重试、本地预览与命令状态

Go、Python 和 TypeScript SDK 在每次创建或分叉时生成一个 `Idempotency-Key`，自动重试期间沿用同一个键。跨调用重试时，请传入原来的键和请求参数。未携带幂等键的写请求只发送一次。参数用法见 [SDK 示例](../sdk/README.md#retries-and-fork-volumes)。

网关运行在 `localhost` 或 `127.0.0.1` 时，在 SDK 返回的预览地址后追加应用路径。网关会移除 `/<端口>-<沙箱 ID>` 前缀，校验沙箱令牌后再转发请求。

命令超时会返回退出码 124，并在命令结果、进程日志和流式退出事件中设置 `timedOut: true`（Python 中为 `timed_out`）。程序也可能自行返回 124，判断超时应以该字段为准。若命令被 Unix 信号终止，退出码为 128 加信号编号。模板预热可用 120 秒，调用方还应为资源准备和快照捕获预留时间。调用方设置的更短期限仍然生效。

## 在 Kubernetes 上分叉沙箱

子沙箱省略 `volumes` 时继承父沙箱挂载，空数组表示清除全部继承挂载，非空数组表示替换挂载列表。挂起或运行中分叉失败后，控制面会保留待处理的快照记录，直到工作节点确认释放。该执行实例随后发来的快照发布请求会被拒绝。

连接中断后重试 `POST /v1/sandboxes/{id}/fork` 时，使用原来的 `Idempotency-Key`，API 会返回原来的分支标识。每次新分叉为匹配的订阅记录一个 `sandbox.forked` 事件，API 恢复后也遵循这个规则。接收方可以按事件 ID 去重。

默认每个新 fork 请求最多创建 64 个子沙箱，可通过 `--max-fork-children` 调整。超限请求在占用名称和捕获父沙箱之前返回 HTTP 422。调低上限后，已受理的操作和携带原幂等键的重试仍可完成。每个 API 副本默认在并发的 fork 请求之间合计最多并行处理 8 个分支，可按工作节点容量设置 `--fork-parallelism`。

## 在 Kubernetes 上共享沙箱卷

在每个工作节点上把共享文件系统挂到同一路径，并确保守护进程可见该挂载，然后通过 API 和网关运行跨节点卷测试。测试覆盖多方并发写、原子重命名、文件与目录同步、数字 UID/GID 和只读保护。[共享卷验证](./SHARED_VOLUMES.md)

## 控制面存储配置

在 API 上设置 `POSTGRES_DSN`，并让 API、网关和工作节点指向同一个 Redis 实例与逻辑库。服务启动时检查依赖。API 的 `/readyz` 检查 PostgreSQL 和 Redis，网关与工作节点检查 Redis。各服务单独通过 `/healthz` 报告进程是否存活。只有允许进程退出后丢失状态的本地开发才适合使用 `--allow-in-memory-stores`，该模式下每个进程各自维护内存数据。

各服务应连接当前可写实例。PostgreSQL 就绪检查会读取恢复模式和事务的只读设置。使用多主机 DSN 时，设置 `target_session_attrs=read-write`，使 pgx 为元数据和咨询锁连接选择可写服务器。故障切换时，先隔离原主库并断开旧客户端连接，再将流量切给已提升的新主库。

Redis 就绪检查通过 Lua 脚本执行 `INFO replication`，读取主从角色与复制历史 ID，并在同一次往返中对保留键 `kt:readiness:writer` 执行条件写入 `SET ... XX`。为访问 Redis 的服务身份授予 `INFO` 以及常规脚本和数据命令权限。探测键应保持不存在，正常探测不会创建它。Redis 主从切换后，新主库必须收到新的工作节点归属报告，才能对外提供路由。若连到只读副本、写入被拒或依赖不可达，受影响的服务返回 HTTP 503。

## Kubernetes 上的 Redis 连接

API Server、网关和工作节点统一使用 `REDIS_URL`，例如 `rediss://redis.example.internal:6379/0`。命令行参数 `--redis-url` 优先于环境变量。可通过 `REDIS_USERNAME` 和 `REDIS_PASSWORD` 提供 ACL 凭据，或在 Secret 中提供含凭据的连接 URL。

使用 `rediss://` 启用 TLS。客户端用系统信任库或 `REDIS_CA_FILE` 指定的 PEM 包校验服务端主机名。双向 TLS 还需挂载 `REDIS_CLIENT_CERT_FILE` 和 `REDIS_CLIENT_KEY_FILE`。使用旧式 host:port 端点时，提供 CA 或客户端证书文件也会启用 TLS。轮换文件后需滚动更新服务。

## Kubernetes 检查点请求的 TLS

API Server 向工作节点 IP 发送检查点请求时，默认校验 kubelet 的服务端证书。若集群用专用签发者，需挂载对应的 kubelet CA 包并设置 `KUBELET_CA_FILE` 或 `--kubelet-ca-file`。证书的 SAN 必须包含节点对外公布的 IP。未显式指定 CA 文件时，API 在集群内使用挂载的服务账户 CA，在集群外使用系统信任库。每个请求都会重新读取服务账户 token，以支持投射令牌轮换。

API 服务账户可以在 `kontinue-sandboxes` 命名空间内读取、创建和删除 Carrier Pod，读取单个 Node，并对 `nodes/checkpoint` 执行 create。更改 `--carrier-namespace` 时，须在目标命名空间安装 Carrier 的 Role 和 RoleBinding。仓库附带的权限已在启用 kubelet webhook 鉴权的 Kubernetes v1.37 上验证。采用其他发行版或版本时要核对 kubelet 鉴权映射。某些旧映射通过 `nodes/proxy` 授权检查点操作，这也会授权访问其他 kubelet 端点，是否授予需由运维人员决定。

本地 Kind 使用自签名 kubelet 证书，部署清单显式启用 `--kubelet-insecure-tls=true`。生产环境应使用前述证书校验配置。
