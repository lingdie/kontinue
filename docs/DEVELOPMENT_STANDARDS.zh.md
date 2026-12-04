# Kontinue 开发规范（Rust + Go）

> 英文原版见 [DEVELOPMENT_STANDARDS.md](./DEVELOPMENT_STANDARDS.md)。

本文档定义了 Kontinue 的语言职责划分、内存与编码安全规则、跨组件契约、链路追踪要求以及里程碑测试门禁。

---

## 1. Rust 与 Go 的职责划分

控制面编排与生态集成留在 Go 中；对内存敏感、要求低 GC 开销以及重系统调用的路径使用 Rust。严禁通过 CGo 将两种语言耦合在一起。

| 组件 | 语言 | 路径 | 选型原因 |
| :--- | :--- | :--- | :--- |
| `ktd`（沙箱内 PID 1） | **Rust** | `crates/ktd` | 每个沙箱运行一个进程。二进制常驻内存（RSS）保持在 **2MB** 以下且**无后台 GC 线程**，可减小 `pages.img` 体积并避免恢复时的 GC 停顿。`waitpid`、cgroup 与 `urandom` 等系统调用封装在安全抽象中。 |
| `kontinue-runsc`（OCI 包装器） | **Rust** | `crates/kontinue-runsc` | 每次生命周期调用均由 `containerd-shim` 拉起。冷启动耗时低于 **0.5ms**，可避开 Go 运行时 5–10ms 的启动开销。 |
| `kontinue-arena-helper`（分片引擎） | **Rust** | `crates/kontinue-arena` | 以 2MiB 对齐分片流式扫描数 GB 级的 `pages.img` 文件，跳过全零页并使用 SIMD BLAKE3 计算差分哈希。若在 Go 中分配同等切片会导致堆内存急剧膨胀。 |
| `kontinue-cri-shim` | **Go** | `cmd/kontinue-cri-shim` | 直接使用上游 `k8s.io/cri-api` gRPC Stub，确保与 Kubelet 和 containerd 之间零协议漂移。 |
| `kontinued`（节点守护进程） | **Go** | `cmd/kontinued` | 负责 CRI 槽位编排、FUSE 视图生命周期管理、跨节点 gRPC P2P 以及 Redis 心跳上报。 |
| `kontinue-apiserver` | **Go** | `cmd/kontinue-apiserver` | 使用 `client-go` 调用 Kubelet `/checkpoint` 及补充 Carrier Pod 池，配合 `pgx/v5` 与 `go-redis/v9`。 |
| `kontinue-gateway` 与 `ktctl` | **Go** | `cmd/kontinue-gateway`、`cmd/ktctl` | 负责 HTTP/WebSocket `ReverseProxy`、`singleflight` 自动唤醒以及多端点链路瀑布图聚合。 |

### 零 CGo（Zero-CGo）

- 所有 Go 二进制均须在 `CGO_ENABLED=0` 模式下构建。
- Rust 与 Go 之间仅通过版本化 JSON（`SnapshotManifest`）、HTTP、gRPC、Unix Socket，或携带 `TRACEPARENT` 环境变量的 CLI 子进程通信，绝不共享内存指针。

---

## 2. 编码规范与内存安全

### 2.1 Rust（`crates/`）

1. **请求路径禁止 panic。** 对外部输入、文件 I/O、网络或 JSON 解析，禁止调用 `.unwrap()` 或 `.expect()`；统一返回 `Result<T, KtError>`。
2. **审计每一处** `unsafe`**。** 仅限于 `libc::sync`、`libc::sethostname`、`libc::waitpid` 等 POSIX 系统调用。每个 `unsafe` 代码块都必须附带 `// SAFETY:` 注释，明确说明内存与并发前置条件。
3. **固定大小流式处理。** 按 2MiB 分片对 `pages.img` 计算哈希（使用 `BufReader` / `pread`）。禁止将数 GB 的镜像一次性读入单个缓冲区。
4. **恒定时间凭证校验。** 对 `X-Bootstrap-Token` 与 `X-Kontinue-Token` 采用恒定时间比较。禁止将令牌或注入的 `EnvVars` 写入日志或追踪（Trace）属性。
5. **跨平台条件编译（cfg）。** Linux 专属特性（`cgroup.freeze`、`/proc/net/tcp`、`sethostname`）须使用 `#[cfg(target_os = "linux")]`，并提供对应的 `#[cfg(not(target_os = "linux"))]` 桩实现，确保 `cargo test` 可在 macOS 上正常执行。

### 2.2 Go（`cmd/`、`internal/`、`pkg/`）

1. **Context 与竞态检查。** 网络、存储及加锁方法的首个参数必须为 `ctx context.Context`。涉及共享状态的改动必须通过 `go test -race`。
2. **平台文件拆分。** Linux 专属调用（`go-fuse/v2` 挂载、`FICLONE`）应放在 `*_linux.go` 中，并在 `*_other.go` 中提供可移植实现。
3. **单调递增** `ExecutionID` **栅栏保护。** 发布或删除 `kt:route:{sandbox_id}` 必须通过比较 `execution_id` 的 Redis Lua 脚本执行。严禁 `DEL` 已被更新生命周期接管的路由。

---

## 3. 链路追踪（Tracing）

1. **强制透传 W3C** `traceparent`**。**
   - HTTP 请求通过 `traceparent` 请求头传递上下文；网关与节点守护进程的响应必须设置 `X-Trace-ID`。
   - gRPC 通过 metadata 传递上下文。
   - 父进程在启动 `kontinue-runsc` 或 `kontinue-arena-helper` 时必须设置 `TRACEPARENT` 环境变量。
2. **Span 命名与属性。**
   - Span 统一命名为 `<component>.<operation>`（例如 `gateway.auto_resume`、`apiserver.hydrate_slot`、`arena.chunk_diff`、`ktd.held_init`）。
   - 关键 Span 须携带 `sandbox.id`、`snapshot.id` 与 `execution.id`；存储路径还须设置 `arena.tier` 与 `chunk.source`。
3. `/debug/traces` **端点。**
   - `kontinue-gateway`、`kontinue-apiserver`、`kontinued` 与 `ktd` 均暴露 `GET /debug/traces`，使 `ktctl trace` 无需依赖外部收集器即可聚合完整调用瀑布图。

---

## 4. 范围边界

- **GPU 快照仍处于延后状态。** `cuda-checkpoint` 仅可作为可选字段出现（例如 `CompatibilityFingerprint.gpuDriverVersion`）。截至 M4 的核心代码不链接 NVIDIA 驱动或 CUDA 运行时。
- **里程碑验收门禁。** 只有同时通过以下全部检查，一个里程碑才算完成：
  1. `cargo test --workspace`
  2. `go test -race ./...`
  3. 面向 `GOOS=linux` 的 `GOARCH=arm64` 与 `GOARCH=amd64` 交叉编译全部通过
