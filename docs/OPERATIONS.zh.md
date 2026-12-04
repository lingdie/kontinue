# Kubernetes 运维指南

[项目首页](../README.zh.md) · [安装指南](../deploy/production/README.md) · [English](OPERATIONS.md)

## 工作节点维护

用 `kubectl cordon <node>` 停止向节点分配新沙箱和创建新 Carrier Pod。已有客体可以继续提供服务和创建检查点。请求重试时，先前已分配的生命周期操作仍在原节点完成。要迁移客体，先挂起，再在兼容且可调度的节点上恢复。维护完成后运行 `kubectl uncordon <node>`。

调度器读取 Kubernetes Node 对象，检查 Ready 状态、删除时间戳和污点。随项目提供的 Carrier 容忍 `dedicated=kontinue-sandbox:NoSchedule`。所有工作节点都不可用时，API 返回 HTTP 503，协调器稍后重试待创建的沙箱。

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

分叉默认继承源沙箱的策略。在 `POST /v1/sandboxes/{id}/fork` 中设置 `children[].egressPolicy`，可以进一步收紧指定子沙箱的策略。显式快照保存源策略、执行代次和 Carrier 层级。源沙箱及其模板删除后，仍可按快照 ID 恢复。旧快照优先沿用原模板的层级，找不到时采用请求指定的层级或系统默认值。恢复请求省略策略时继承原策略，提供更宽的策略时取交集，`{"allow":[]}` 会阻止所有新建出站连接。沙箱和快照的响应都包含已保存的沙箱级规则。每份策略（含计算出的交集）允许的 allow 与 deny 条目合计最多 256 条，每条 allow 最多 64 个端口。

Go、Python 和 TypeScript SDK 均可在创建或分叉时传入策略。所有节点都缺少沙箱级策略支持时，受限请求返回 HTTP 503，并保留原 ID，等待可执行策略的节点。即使设置 `--require-egress-policy=false`，带沙箱级限制的请求仍须满足这个条件。

设置 `KONTINUE_TENANT_TOKEN` 后，可运行 `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` 验证整个生命周期。演练在单独的沙箱中启动回显服务，集群和租户策略需要放行到 Carrier 地址的 23841 和 23842 端口上的 TCP 和 UDP。在专用双节点集群中可加上 `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"`，临时封锁源节点的调度，在另一节点验证恢复结果。

API 默认启用 `--require-egress-policy=true`。它选择已声明支持 Carrier 出站策略的节点，并以资源所有者身份请求受策略保护的激活。所有节点都不满足条件时，新建沙箱或模板返回 HTTP 503。合适的节点注册后，处理流程沿用原 ID 继续。工作节点和 API 副本应使用同一发行版本。较早启动的沙箱可以通过挂起后恢复来应用策略。本地开发若需放开访问，可在 API 设置 `--require-egress-policy=false`，并省略节点策略文件。

独立 gVisor 驱动使用 host 网络模式，网络范围限定在 Carrier Pod 自己的网络命名空间内。启用 `KONTINUE_HOST_NSENTER=true` 时，节点守护进程需要访问宿主的 PID 命名空间，并使用带 nf_tables 和 conntrack 的 Linux 5.6 或更高版本。节点镜像提供 `ip`、`nft` 和 `nsenter`。守护进程核实 CRI 分配和 Pod IP 后，在启动期间固定使用该网络命名空间，支持 CNI 命名空间名称和 CRI 报告的沙箱 PID。上报出站策略能力前及之后的定期检查中，节点会在临时网络命名空间内安装测试过滤器。检查失败后，节点撤销就绪状态并停止接收受保护的沙箱，直到检查通过。可在装有 iproute2、util-linux、nftables 并具备 CAP_SYS_ADMIN、CAP_NET_ADMIN 的 Linux 主机上运行 `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` 验证过滤器。

## 租户认证与令牌轮换

通过 `--tenant-keys-file` 或 `KONTINUE_TENANT_KEYS_FILE`，让 API 读取挂载的 Secret 目录中的 `tenants.json`。每个租户可映射到一个 bearer token 或一组可接受的 token。轮换时先同时发布新旧令牌，确认每个 API 副本都接受新令牌，再切换客户端并移除旧令牌。每次完整提交文件，副本会跟随 kubelet 投射后的原子替换更新。文件缺失或无效时，API 拒绝租户请求，就绪检查失败，直至修复。本地开发如需明确关闭租户认证，可使用 `--allow-unauthenticated-tenants`。

## 运维人员查询链路

API、网关和工作节点通过 `GET /debug/traces` 提供运维链路查询。可设置专用 `KONTINUE_TRACE_TOKEN`，或用 `KONTINUE_TRACE_TOKENS_FILE` 指向挂载的 Secret 目录中的 JSON bearer token 数组，后者优先。未配置凭据时，端点返回 HTTP 404。令牌文件无效时，链路请求返回 503。运行时辅助进程通过节点本地的 Unix socket 上报 span。

轮换时同时发布新旧令牌，在每个服务实例上验证读取，切换链路查询客户端，然后移除旧令牌。在运行 `ktctl trace` 的机器上设置 `KONTINUE_TRACE_TOKEN`。运维访问可走 Kubernetes 端口转发或 HTTPS Ingress。

## 文件签名 URL 的密钥轮换

所有 API 副本须使用同一组签名密钥。设置 `KONTINUE_FILE_URL_KEYS_FILE` 指向挂载的 Secret 目录中的 JSON 字符串数组。第一把密钥为新 URL 签名，所有密钥都可用于验证上传与下载。文件缺失或无效时，签名文件传输、链接创建和就绪检查都会返回 HTTP 503。使用单个静态密钥时也可设置 `KONTINUE_FILE_URL_SECRET`。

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

## 在 Kubernetes 上分叉沙箱

连接中断后重试 `POST /v1/sandboxes/{id}/fork` 时，使用原来的 `Idempotency-Key`，API 会返回原来的分支标识。每次新分叉为匹配的订阅记录一个 `sandbox.forked` 事件，API 恢复后也遵循这个规则。接收方可以按事件 ID 去重。从旧版分叉通知处理逻辑升级时，先完成在途分叉并切换全部 API 副本，再恢复流量。

默认每个新 fork 请求最多创建 64 个子沙箱，可通过 `--max-fork-children` 调整。超限请求在占用名称和捕获父沙箱之前返回 HTTP 422。调低上限后，已受理的操作和携带原幂等键的重试仍可完成。每个 API 副本默认在并发的 fork 请求之间合计最多并行处理 8 个分支，可按工作节点容量设置 `--fork-parallelism`。

## 在 Kubernetes 上共享沙箱卷

在每个工作节点上把共享文件系统挂到同一路径，并确保守护进程可见该挂载，然后通过 API 和网关运行跨节点卷测试。测试覆盖多方并发写、原子重命名、文件与目录同步、数字 UID/GID 和只读保护。[共享卷验证](./SHARED_VOLUMES.md)

## 控制面存储配置

在 API 上设置 `POSTGRES_DSN`，并让 API、网关和工作节点指向同一个 Redis 实例与逻辑库。服务启动时检查依赖。API 的 `/readyz` 检查 PostgreSQL 和 Redis，网关与工作节点检查 Redis。各服务单独通过 `/healthz` 报告进程是否存活。只有允许进程退出后丢失状态的本地开发才适合使用 `--allow-in-memory-stores`，该模式下每个进程各自维护内存数据。

各服务应连接当前可写实例。PostgreSQL 就绪检查会读取恢复模式和事务的只读设置。使用多主机 DSN 时，设置 `target_session_attrs=read-write`，使 pgx 为元数据和咨询锁连接选择可写服务器。故障切换时，先隔离原主库并断开旧客户端连接，再将流量切给已提升的新主库。

Redis 就绪检查通过 Lua 脚本执行 `INFO replication`，读取主从角色与复制历史 ID，并在同一次往返中对保留键 `kt:readiness:writer` 执行条件写入 `SET ... XX`。为访问 Redis 的服务身份授予 `INFO` 以及常规脚本和数据命令权限。探测键应保持不存在，正常探测不会创建它。Redis 主从切换后，新主库必须收到新的工作节点归属报告，才能对外提供路由。若连到只读副本、写入被拒或依赖不可达，受影响的服务返回 HTTP 503。

## Kubernetes 上的 Redis 连接

API Server、网关和工作节点支持 `REDIS_URL`（如 `rediss://redis.example.internal:6379/0`）以及原有的 `REDIS_ADDR=host:port`。显式指定的 `--redis-addr` 优先，其次是 `REDIS_URL`、`REDIS_ADDR`。可通过 `REDIS_USERNAME` 和 `REDIS_PASSWORD` 提供 ACL 凭据，或在 Secret 中提供含凭据的连接 URL。

使用 `rediss://` 启用 TLS。客户端用系统信任库或 `REDIS_CA_FILE` 指定的 PEM 包校验服务端主机名。双向 TLS 还需挂载 `REDIS_CLIENT_CERT_FILE` 和 `REDIS_CLIENT_KEY_FILE`。使用旧式 host:port 端点时，提供 CA 或客户端证书文件也会启用 TLS。轮换文件后需滚动更新服务。

## Kubernetes 检查点请求的 TLS

API Server 向工作节点 IP 发送检查点请求时，默认校验 kubelet 的服务端证书。若集群用专用签发者，需挂载对应的 kubelet CA 包并设置 `KUBELET_CA_FILE` 或 `--kubelet-ca-file`。证书的 SAN 必须包含节点对外公布的 IP。未显式指定 CA 文件时，API 在集群内使用挂载的服务账户 CA，在集群外使用系统信任库。每个请求都会重新读取服务账户 token，以支持投射令牌轮换。

API 服务账户可以在 `kontinue-sandboxes` 命名空间内读取、创建和删除 Carrier Pod，读取单个 Node，并对 `nodes/checkpoint` 执行 create。更改 `--carrier-namespace` 时，须在目标命名空间安装 Carrier 的 Role 和 RoleBinding。仓库附带的权限已在启用 kubelet webhook 鉴权的 Kubernetes v1.37 上验证。采用其他发行版或版本时要核对 kubelet 鉴权映射。某些旧映射通过 `nodes/proxy` 授权检查点操作，这也会授权访问其他 kubelet 端点，是否授予需由运维人员决定。

本地 Kind 使用自签名 kubelet 证书，部署清单显式启用 `--kubelet-insecure-tls=true`。生产环境应使用前述证书校验配置。
