# Kontinue

English · [简体中文](README.zh.md) · [Documentation source](https://github.com/lingdie/kontinue-website)

Kontinue runs stateful agent sandboxes on Kubernetes. Its default gVisor platform, `systrap`, works on Linux workers without `/dev/kvm`. A sandbox can mount an NFS workspace, suspend on one worker, and resume on a compatible worker with its process memory intact. You can also fork a running sandbox or capture an initialized application as a reusable memory template. [Kubernetes installation](deploy/production/README.md) · [Two-worker NFS recovery test](docs/SHARED_VOLUMES.md#mount-loss-and-worker-upgrade-verification)

## Kontinue, OpenSandbox and E2B

Deployment and feature details were checked against the linked documentation on December 3, 2026.

### Deployment

| Platform | Where it runs | What the sandbox worker needs |
| --- | --- | --- |
| Kontinue | Self-hosted Kubernetes. The Helm chart uses PostgreSQL, Redis and S3-compatible storage. | Operator-managed Linux nodes with gVisor, containerd and the Kontinue CRI shim. The default `systrap` path works without nested virtualization. [Worker setup](deploy/production/README.md#prepare-the-cluster) |
| OpenSandbox | Self-hosted Docker or Kubernetes, with a choice of runtimes. | Ordinary containers and gVisor with `systrap` can run without KVM. The Firecracker-backed Fast Sandbox runtime requires workers with `/dev/kvm`. [Runtime options](https://open-sandbox.ai/guides/secure-container) · [Firecracker requirements](https://open-sandbox.ai/architecture/fast-sandbox/firecracker) |
| E2B | Managed cloud, managed BYOC in your VPC, or the self-hosted E2B Runtime. | E2B manages the hosts for its cloud service. Self-hosting its Firecracker runtime requires Linux hosts with KVM access. [BYOC](https://docs.e2b.dev/byoc.md) · [Self-hosting requirements](https://github.com/e2b-dev/runtime/blob/main/DEV-LOCAL.md) |

Restoring a process from memory requires the destination to match the source architecture, CPU profile and runsc version. [Restore compatibility](deploy/production/README.md#upgrade-workers-with-active-guests)

### Features

| Capability | Kontinue | OpenSandbox | E2B |
| --- | --- | --- | --- |
| Resume with process memory | gVisor checkpoint and restore on compatible workers | Fast Sandbox restores VM memory. BatchSandbox's default snapshot saves the root filesystem. Its optional QEMU mode also saves guest memory. [Pause and resume](https://open-sandbox.ai/guides/pause-resume) | Pause and resume preserve memory and files. [Persistence](https://docs.e2b.dev/sandbox/persistence.md) |
| Branch a running sandbox | One fork request creates multiple children with individual CPU and memory limits. [Fork API](internal/apiserver/fork.go) | Fast Sandbox can capture a running sandbox and create new sandboxes from that snapshot. [Snapshot workflow](https://open-sandbox.ai/architecture/fast-sandbox/checkpoints) | One fork call creates multiple children from one live snapshot. [Fork API](https://docs.e2b.dev/sandbox/fork.md) |
| Shared files across sandboxes | Workers mount the same NFS export. Sandboxes can mount a volume read/write or read-only. [Two-worker NFSv4.0 test](docs/SHARED_VOLUMES.md#recorded-workload-on-2026-12-01) | Kubernetes container workloads can mount persistent volume claims. The Fast Sandbox adapter currently rejects volume mounts. [Volume support by backend](https://open-sandbox.ai/architecture/#_5-3-volumes) | E2B Volumes can be shared across sandboxes and are in private beta. [Volumes](https://docs.e2b.dev/volumes.md) |
| GPU inside the sandbox | CPU-only today. [Current scope](docs/ARCHITECTURE.md) | The Kubernetes container backend maps GPU requests to extended resources on GPU-equipped nodes. [Kubernetes runtime](https://open-sandbox.ai/architecture/#_4-2-kubernetes-runtime) | CPU-only, including BYOC. [GPU FAQ](https://docs.e2b.dev/faq/gpu-support.md) |

### Performance

The M1 benchmark times what a client waits for, from submitting a create request until the guest answers an HTTP probe through the gateway. Each deployment ran three rounds of 200 attempts in waves of ten. Percentiles pool the successful attempts across all three rounds.

| M1 deployment | Successful / attempted | P50 (ms) | P90 (ms) | P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Kontinue on gVisor | 600 / 600 | 329.4 | 641.6 | 1,021.7 |
| OpenSandbox Fast Sandbox on Firecracker | 596 / 600 | 637.8 | 866.5 | 1,495.4 |

Kontinue ran on a 4-vCPU GitHub-hosted VM. OpenSandbox ran on a 96-logical-CPU KVM host. The guest images, SDKs and network policies also differed. OpenSandbox had the lower P99 in two of the three individual rounds. [Reproduce the M1 workload](benchmark/README.md#opensandbox-m1-workload)

**E2B ran a different workload.** Its published test measured 50 ms for warm, sequential starts with E2B Embed on a dual-socket NVIDIA Vera server. A comparison with the M1 figures would require an E2B run at the same concurrency and guest HTTP readiness boundary. [E2B test methodology](https://e2b.dev/resources/nvidia-vera-brings-faster-compute-to-e2b-sandboxes)

## One memory template, two sandboxes

Our demo starts a Python service that builds an index, generates a random marker in memory, and sets a counter to zero. The warmup script waits for an HTTP response before returning. Kontinue bakes the template, releases the builder, and creates two sandboxes from the same template ID. Here is one run on a local Kind cluster.

```text
Clone  Request      Bake marker       Hits  Index lookup
A      GET  /state  33ce91d22ab6d8b0     0  42
B      GET  /state  33ce91d22ab6d8b0     0  42
A      POST /inc    33ce91d22ab6d8b0     1  42
B      GET  /state  33ce91d22ab6d8b0     0  42
```

The matching marker shows that both processes inherited the same initialization. Incrementing A leaves B's counter at zero. The demo also checks that the clones have distinct sandbox IDs and access tokens. [Run the demo on Kind](#local-kind-cluster) · [Read the Python example](examples/demo_memory_template.py)

**Bake.** `POST /v1/templates` runs the warmup script in a builder sandbox and requests a checkpoint through the Kubelet Checkpoint API. Kontinue's CRI shim forwards the request to the node daemon, which freezes the guest workload and calls `runsc checkpoint`. Arena stores the memory image in content-addressed 2 MiB chunks. [Template builder](internal/apiserver/template.go) · [Kubelet Checkpoint API](https://kubernetes.io/docs/reference/node/kubelet-checkpoint-api/)

**Clone.** Each `POST /v1/sandboxes` allocates a Carrier slot and restores the snapshot into a separate gVisor sandbox. A warm Carrier already has a Pod IP and network namespace. A locally pinned template lets the restore view reference the snapshot files through hard links. Inside the restored guest, `ktd` binds the new instance's identity and credentials before thawing the workload. The control plane publishes the route after activation. [Template-to-sandbox walkthrough](docs/TEMPLATE_TO_SANDBOX.md)

## What Kontinue does

Kontinue separates a tenant sandbox from the Kubernetes infrastructure that hosts it.

- **The API Server** owns lifecycle state, idempotent creation, placement, checkpoint coordination, recovery, template builds, and fenced route publication.
- **The Gateway** resolves a sandbox route, admits traffic through Redis, resumes suspended sandboxes with singleflight, and proxies HTTP, WebSocket, and SDK traffic to the guest.
- **Carrier Pods** are pre-warmed Kubernetes shells. They provide the Pod UID, CNI network namespace, Pod IP, and Kubelet-visible container identity that should survive a hot swap.
- **`kontinued`** owns a node’s Carrier slots, snapshot restore view, gVisor activation, recovery journal, route readiness report, and release path.
- **Arena** restores a snapshot from three locality tiers. L1 uses a pinned tmpfs view, L2 materializes chunks from the local CAS, and L3 exposes a lazy ArenaFS view that reads from a peer or the shared object store.
- **`ktd`** is the in-guest PID 1. HeldInit validates the execution fence, injects tenant state, resets guest identity, and thaws the restored workload.
- **The Flight Recorder** keeps a bounded local span buffer. Go services and Rust components use the same recorded span shape so `ktctl trace` and the landing page can render a distributed waterfall.

The system does not require an external collector for the local trace workflow. HTTP uses W3C `traceparent`, responses expose `X-Trace-ID`, and important spans carry sandbox, snapshot, execution, slot, node, restore mode, and Arena tier attributes.

## Request lifecycle

The main path starts at `POST /v1/sandboxes` and ends when the guest route is safe to publish.

1. The caller submits a template or base image, resource limits, environment variables, volumes, and an idempotency key.
2. The API Server creates a durable `CREATING` record with `ExecutionID=1` and a lifecycle identifier.
3. Placement filters hardware compatibility, ranks snapshot locality, and claims an idle Carrier slot through Redis. An empty pool can request a cold Carrier through Kubernetes.
4. The API Server calls `ActivateSlot` on the node daemon. The daemon prepares an L1, L2, L3, or cold restore path and asks the gVisor wrapper to start the guest inside the Carrier network namespace.
5. `ktd` runs HeldInit. It validates the lifecycle fence, injects tenant environment, resets guest identity, and resumes the workload.
6. The node reports activation. The API Server commits `RUNNING` in PostgreSQL and publishes a Redis route fenced by `ExecutionID`, slot identity, and lifecycle identity.
7. The caller receives the sandbox response and its access token. Subsequent traffic goes through the Gateway directly to the guest route.

Suspension drains the route before checkpointing. The split checkpoint is stored as a manifest plus non-zero 2 MiB BLAKE3 chunks. Resume advances the execution fence before restoring and publishing a new route, so an old lifecycle cannot overwrite a newer one.

## Architecture walkthrough

[`ilograph.yaml`](ilograph.yaml) (and its Chinese counterpart [`ilograph.zh.yaml`](ilograph.zh.yaml)) is the source model for the architecture views. It includes resource ownership, external dependencies, the Create Sandbox sequence, the hot Serve Request path, Auto Resume, Suspend Sandbox, Build Template, runtime topology, and restore tiers. The sequence descriptions include the implementation file and line that owns each important transition.

The separate `kontinue-landing` repository hosts the English and Chinese landing pages, the interactive Ilograph HTML exports, and the Node.js server for the live sandbox lab. Run `npm start` from that repository to view the diagrams or connect the lab to a running cluster.

## Repository layout

| Path | Responsibility |
| --- | --- |
| `cmd/kontinue-apiserver` | Lifecycle API process |
| `cmd/kontinue-gateway` | Edge HTTP and WebSocket proxy |
| `cmd/kontinued` | Node-local slot and restore daemon |
| `cmd/kontinue-cri-shim` | CRI proxy and checkpoint interception |
| `cmd/ktctl` | CLI for traces, sandboxes, templates, dashboard, and signed files |
| `internal/apiserver` | Lifecycle orchestration, placement, checkpoint, recovery, auth, and webhook handlers |
| `internal/gateway` | Route admission, proxying, and auto-resume singleflight |
| `internal/node` | Hydration, Arena restore, gVisor driver, recovery, and node ownership |
| `internal/store` | PostgreSQL and Redis contracts plus in-memory test stores |
| `pkg/protocol` | Versioned Go/Rust JSON, HTTP, gRPC, and lifecycle contracts |
| `pkg/telemetry` | OpenTelemetry setup, W3C propagation, Flight Recorder, and debug trace handler |
| `crates/ktd` | In-guest PID 1 and file, PTY, exec, and HeldInit operations |
| `crates/kontinue-runsc` | Rust gVisor OCI wrapper |
| `crates/kontinue-arena` | Rust snapshot chunk helper |
| `sdk/python` | Python SDK and PTY tests |
| `sdk/typescript` | TypeScript SDK entry point and PTY e2e test |
| `deploy` | Kubernetes platform permissions, Helm chart and Kind development manifests |
| `hack` | Kind setup, deployment, e2e, benchmark, and recovery scripts |

## Kubernetes installation

For an installation using external PostgreSQL, Redis and S3-compatible storage, prepare the workers, trust bundles and credentials, then install the Helm chart. [Kubernetes installation guide](deploy/production/README.md)

## Local Kind cluster

The development deployment expects Docker, kind, kubectl, Helm or the Cilium CLI, Go, Rust, Python, and worker nodes that can mount `/dev/fuse`.

```bash
make kind-up
```

`make kind-up` creates the `kontinue-dev` cluster, installs Cilium, builds and imports images, and applies `deploy/`. The Kind config maps the API Server to `127.0.0.1:18081` and the Gateway to `127.0.0.1:18080`.

With the cluster running, load the local development tenant credential and run the two-clone experiment. The script deletes the sandboxes and template it creates.

```bash
export KONTINUE_TENANT_TOKEN="$(kubectl --context kind-kontinue-dev -n kontinue-system get secret kontinue-api-credentials -o json | python3 -c 'import base64,json,sys; v=json.loads(base64.b64decode(json.load(sys.stdin)["data"]["tenants.json"]))["local"]; print(v[0] if isinstance(v, list) else v)')"
python3 examples/demo_memory_template.py
```

For the full lifecycle including authenticated files, application ports, fork, and auto-resume, run `make kind-e2e` or `python3 examples/demo_lifecycle.py`.

Set `KONTINUE_TRACE_TOKEN` to the operator credential from the cluster Secret to query traces. Then point the landing page at the forwarded API and trace endpoints. Tear the cluster down with:

```bash
make kind-down
```

### Worker maintenance

Cordon a worker with `kubectl cordon <node>` to stop new sandbox assignments and Carrier Pod provisioning there. Existing guests continue serving and can still checkpoint. A previously assigned lifecycle completes on its original worker after an API retry. To move a guest, suspend it and resume it on an eligible compatible worker. Use `kubectl uncordon <node>` to admit new work again.

Fresh placement reads the Kubernetes Node and requires Ready status, no deletion timestamp and compatible scheduling taints. The bundled Carrier tolerates `dedicated=kontinue-sandbox:NoSchedule`. If all workers are unavailable, the API returns HTTP 503 and its reconciler retries pending creations.

### Carrier egress on Kubernetes

The Kubernetes manifests mount the `kontinue-carrier-egress` ConfigMap on the workers and deny new outbound connections by default. Customize its `policy.json` before deploying. To use another ConfigMap, mount the directory and set `KONTINUE_EGRESS_POLICY_FILE` or `--egress-policy-file` on every worker. To permit a service, specify its destination network, protocol and ports. For example, this policy permits HTTPS to one address.

```json
{
  "deny": ["169.254.0.0/16"],
  "allow": [{"cidr": "192.0.2.10/32", "protocol": "tcp", "ports": [443]}]
}
```

Explicit denies take precedence. Include both address families used by the deployment and grant DNS explicitly when required. Loopback, established inbound replies and IPv6 neighbor discovery remain available for guest operation. Every new cold start, template builder, fork and restore installs the current filter before starting the guest. Running executions keep their installed filter. To apply a change to them, suspend and resume them on updated workers. Wait for ConfigMap projection on each worker before resuming. An invalid projection fails worker readiness and blocks new executions until repaired.

To narrow access for a tenant, add a `tenants` object to the same file. Keys are the tenant names in the API credentials. For example, adding `"tenants":{"offline":{"allow":[]}}` to the policy above blocks outbound HTTPS for the `offline` tenant. Listed tenants can reach a destination only when both their policy and the top-level policy permit it. Unlisted tenants use the top-level policy. The API supplies the owner recorded on the sandbox or template, including when the gateway wakes a sandbox or the reconciler retries a build.

To restrict a single sandbox, send an authenticated `POST /v1/sandboxes` with its usual create options and an `egressPolicy`. For example, this guest can open HTTPS connections to one address when both operator policies also permit the connection.

```json
{
  "baseImage": "ghcr.io/lingdie/kontinue/python-agent:dev",
  "egressPolicy": {
    "allow": [{"cidr": "192.0.2.10/32", "protocol": "tcp", "ports": [443]}]
  }
}
```

A fork inherits its source policy. To narrow one or more children, send `POST /v1/sandboxes/{id}/fork` and set `children[].egressPolicy` on those children. Explicit snapshots retain the source policy, execution generation and Carrier tier. You can restore by snapshot ID after deleting the source sandbox and its template. Older snapshots use the original template tier when available, or the default tier unless the request supplies one. Restoring with an omitted policy inherits it, requesting a broader policy still yields the intersection, and `{"allow":[]}` blocks all new outbound connections. A sandbox or snapshot response includes its stored sandbox-level rules. Each policy, including the computed intersection, supports up to 256 allow and deny entries combined and 64 ports per allow entry.

The Go, Python and TypeScript SDKs accept the policy on the same create and fork operations. If all workers lack sandbox-policy support, the restricted request returns HTTP 503 and keeps its original ID until a capable worker is available. This requirement also applies with `--require-egress-policy=false`.

To verify the lifecycle, run `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` with `KONTINUE_TENANT_TOKEN` set. The drill starts an echo service inside its own guest. Its cluster and tenant profiles must permit TCP and UDP to Carrier addresses on ports 23841 and 23842. On a dedicated two-worker cluster, add `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"` to temporarily cordon the source worker and verify the restored guest on the other node.

The API defaults to `--require-egress-policy=true`. It selects workers advertising Carrier egress and requests a protected activation bound to the resource owner. If every worker is ineligible, new sandbox and template requests return HTTP 503. Their original IDs resume processing when a capable worker registers. Deploy workers and API replicas from the same release. Suspend and resume older running guests to apply the policy. For unrestricted local development, run the API with `--require-egress-policy=false` and omit the policy file on the workers.

This configuration uses the standalone gVisor driver with host networking inside the Carrier Pod's own network namespace. With `KONTINUE_HOST_NSENTER=true`, the worker needs the node PID namespace and Linux 5.6 or later with nf_tables and conntrack. The worker image supplies `ip`, `nft` and `nsenter`. The daemon verifies the CRI assignment and Pod IP, then pins the namespace through startup. It accepts both a named CNI namespace and the sandbox PID reported by CRI. Before advertising egress support, and periodically afterward, the worker installs a test filter in a disposable network namespace. A failed check withdraws readiness and protected placement until it passes. Verify the Linux packet filter in disposable namespaces with `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` on a host with iproute2, util-linux, nftables, CAP_SYS_ADMIN and CAP_NET_ADMIN.

### Tenant authentication and rotation

Configure the API with `--tenant-keys-file` or `KONTINUE_TENANT_KEYS_FILE` pointing at a mounted Secret directory's `tenants.json`. The file maps each tenant name to one bearer token or a list of accepted tokens. To rotate without interrupting callers, publish both tokens, check that each API replica accepts the new token, switch clients and then remove the old token. Each replica follows atomic file replacement. Publish the whole document in one update and allow time for kubelet projection. Missing or invalid files keep tenant requests closed and fail readiness until corrected. For an intentionally unauthenticated local API, set `--allow-unauthenticated-tenants`.

### Operator trace access

The API, gateway and worker expose `GET /debug/traces` to operators. Configure a dedicated `KONTINUE_TRACE_TOKEN` or point `KONTINUE_TRACE_TOKENS_FILE` at a JSON array of bearer tokens in a mounted Secret directory. The file takes precedence. With no credential configured the endpoint returns HTTP 404. An invalid file returns 503 on trace requests. Runtime helpers publish spans through the worker’s local Unix socket.

To rotate, publish both tokens, test a read on every service instance, switch trace clients, then remove the retired token. Set `KONTINUE_TRACE_TOKEN` on the machine running `ktctl trace`. Use a protected transport such as a Kubernetes port-forward or HTTPS ingress for operator access.

### Signed file URL key rotation

Give every API replica the same signing keys. Set `KONTINUE_FILE_URL_KEYS_FILE` to a JSON array of secret strings in a mounted Secret directory. The first entry signs new URLs and all entries verify downloads and uploads. A missing or invalid file makes signed transfers, link creation and readiness return HTTP 503. For a single static key, the API also accepts `KONTINUE_FILE_URL_SECRET`.

To migrate existing links, put the current secret first. Publish `["old", "new"]` with the real key values, verify projection on every replica, then publish `["new", "old"]`. Wait one hour after the last replica switches signers for all old links to expire, then remove the old key. Removing a compromised key immediately revokes its links as each replica receives the update.

### Worker RPC identities on Kubernetes

The API server, worker daemon and host CRI shim require mutual TLS for worker RPCs. On each process set `NODE_RPC_CA_FILE`, `NODE_RPC_CERT_FILE` and `NODE_RPC_KEY_FILE` to mounted PEM files. Issue the three workload identities under a dedicated RPC CA. Each certificate carries exactly one URI subject alternative name.

| Workload | URI SAN | Certificate usage and permissions |
| --- | --- | --- |
| API server | `spiffe://kontinue.internal/apiserver` | Client authentication. Manages slots, prepares checkpoints and reads their results. |
| Worker | `spiffe://kontinue.internal/worker/<node-name>` | Server and client authentication. Serves its own node endpoint and reads manifests and chunks from worker peers. |
| CRI shim | `spiffe://kontinue.internal/cri-shim/<node-name>` | Client authentication. Executes prepared kubelet checkpoints on its own worker. |

Use the Kubernetes node name for both worker and shim (`NODE_NAME` or `--node-id`). The worker certificate also needs an IP or DNS SAN for the advertised RPC address and an IP SAN for `127.0.0.1` when the local shim connects through loopback. Provision each node with its own worker and shim keys. Clients verify both the destination address and the assigned worker identity.

The services reload leaf certificates at each new handshake and drain long-lived connections after five minutes. Roll out a CA change with an overlapping trust bundle before replacing certificates. Local Kind manifests and the Kind shim setup explicitly enable `--node-rpc-insecure=true` for development.

### Private snapshot storage on Kubernetes

Set `CAS_HTTP_URL` on the API server and workers to the HTTPS URL of the bucket or prefix (for example `https://minio.example.internal/kontinue`). Set `CAS_S3_REGION` to the bucket region to enable S3 Signature Version 4 for checkpoints, restores and garbage collection. Mount a PEM bundle at `CAS_CA_FILE` for an internal certificate authority. The gateway does not access the bucket.

The AWS SDK resolves signing credentials for each request through its credential cache. Supply a workload identity or inject `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`. The worker needs to read and write objects. The API needs to read and delete objects. Grant scoped `s3:ListBucket` so a missing key returns 404 for existence checks. Existing HTTP endpoints can use `CAS_AUTH_TOKEN` for bearer authentication. The bundled Kind manifest uses an anonymous development bucket.

For a rotating bucket account, set `CAS_S3_CREDENTIALS_FILE` to a file in a mounted Secret directory and set `CAS_S3_REGION`. Supply one JSON object containing `AccessKeyId`, `SecretAccessKey`, and optionally `SessionToken` and RFC 3339 `Expiration`. The API, workers and `ktctl` use the newly projected file on the next signed request. A missing, invalid or expired credential fails the request before transmission. Grant the replacement account the required bucket permissions, publish the entire credential document atomically, confirm projection on all clients, then revoke the old account. Mount the directory so Kubernetes can replace the file.

Clients can set `snapshotId` on `POST /v1/sandboxes/{id}/snapshots` to retry a capture. A running execution reusing its own name receives the original published snapshot. Other executions and captures using retired names receive HTTP 409. A pending capture resumes after API replacement and holds off suspend and fork until publication. PostgreSQL retains one name claim per capture after garbage collection.

When upgrading an installation that predates snapshot name claims, drain checkpoint-producing requests and allow pending captures to finish. Stop the old API replicas before allowing the upgraded replicas to publish to the same bucket. Existing snapshot records remain readable and restorable.

After restoring PostgreSQL and the bucket, run `ktctl verify-snapshots` to read and checksum the checkpoint artifacts and memory chunks referenced by the restored metadata. The cross-cluster drill also verifies live guest memory, volume data and existing credentials. [Disaster recovery procedure](./docs/DISASTER_RECOVERY.md)

### Sandbox forks on Kubernetes

Use an `Idempotency-Key` when retrying `POST /v1/sandboxes/{id}/fork` after a disconnected request. The API returns the original branch identities. Each new fork records one `sandbox.forked` event for matching subscriptions, including after API recovery. Receivers can deduplicate delivery attempts by event ID. For an upgrade from the earlier fork notification handler, finish in-flight forks and switch all API replicas before resuming fork traffic.

The API accepts up to 64 children per new fork by default. Set `--max-fork-children` to change that limit. A request over the limit receives HTTP 422 before reserving names or capturing the parent. Lowering the limit preserves accepted operations and their keyed retries. Each API replica dispatches up to eight branch workers across concurrent fork requests. Set `--fork-parallelism` to tune that concurrency for the available worker capacity.

### Shared sandbox volumes on Kubernetes

Mount the shared filesystem at the same path on every worker and in the daemon, then run the cross-node volume workload against the API and gateway. It exercises simultaneous writers, atomic rename, file and directory sync, numeric ownership and read-only enforcement. [Shared volume qualification](./docs/SHARED_VOLUMES.md)

### Control-plane store configuration

Set `POSTGRES_DSN` on the API and configure the same Redis catalog on the API, gateway and workers. Each service checks for required endpoints before starting. The API’s `/readyz` checks PostgreSQL and Redis. The gateway and workers check Redis. Their `/healthz` endpoints report process liveness independently. Use `--allow-in-memory-stores` only for local development that can discard state on process exit. Each process has its own in-memory catalog.

Point each service at the current writer. PostgreSQL readiness checks recovery mode and the transaction's read-only setting. For a multi-host PostgreSQL DSN, set `target_session_attrs=read-write` so pgx selects a writable server when opening metadata and advisory-lock connections. During failover, fence the former writer and close its client connections before routing traffic to the promoted server.

Redis readiness reads the primary role and replication history ID through a Lua script using `INFO replication`, and sends a conditional `SET ... XX` on the reserved key `kt:readiness:writer` in one round trip. Grant the catalog identity access to `INFO` alongside its normal scripting and data commands. Leave the probe key absent. A healthy probe creates no key. After promotion, routing requires a fresh worker ownership report on the new primary. A replica, a denied write or an unreachable dependency makes the affected service return HTTP 503.

### Redis connections on Kubernetes

The API server, gateway and worker accept `REDIS_URL` (for example `rediss://redis.example.internal:6379/0`) or the existing `REDIS_ADDR=host:port`. An explicit `--redis-addr` takes precedence, followed by `REDIS_URL` and `REDIS_ADDR`. Provide ACL credentials through `REDIS_USERNAME` and `REDIS_PASSWORD`, or through a Secret containing the connection URL.

Use `rediss://` for TLS. The client verifies the server hostname with the system trust store or a PEM bundle mounted at `REDIS_CA_FILE`. For mutual TLS, mount both `REDIS_CLIENT_CERT_FILE` and `REDIS_CLIENT_KEY_FILE`. A legacy host:port endpoint also enables TLS when given CA or client certificate files. Roll out the services after rotating these files.

### Checkpoint TLS on Kubernetes

The API server verifies kubelet serving certificates by default when it sends a checkpoint request to the worker IP. Mount the kubelet serving CA bundle and set `KUBELET_CA_FILE` or `--kubelet-ca-file` when your cluster uses a dedicated signer. The certificate must include the advertised worker IP in its subject alternative names. Without an explicit file, the API uses the mounted service-account CA in Kubernetes or the system trust store outside the cluster. The service-account token is read for each request so projected token rotation takes effect.

The API service account can get, create and delete Carrier Pods in `kontinue-sandboxes`, read individual Nodes and create `nodes/checkpoint`. When changing `--carrier-namespace`, install the Carrier Role and RoleBinding in that namespace. The bundled permissions were verified on Kubernetes v1.37 with webhook kubelet authorization. Check the kubelet authorization mapping when qualifying a different distribution or version. Older mappings that authorize checkpoint requests through `nodes/proxy` require a separate operator decision because that permission covers other kubelet endpoints.

The bundled Kind deployment explicitly enables `--kubelet-insecure-tls=true` for its local self-signed kubelets. Omit that development flag in a production deployment.

## API examples

Create a sandbox from a ready template:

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

Inspect the tenant-scoped dashboard:

```bash
curl http://127.0.0.1:8081/v1/dashboard \
  -H "Authorization: Bearer $KONTINUE_TENANT_TOKEN"
```

Inspect a trace by the `X-Trace-ID` returned from the create request:

```bash
curl "http://127.0.0.1:8081/debug/traces?trace_id=$TRACE_ID" \
  -H "Authorization: Bearer $KONTINUE_TRACE_TOKEN"
```

`ktctl trace` aggregates the same endpoint shape from the command line:

```bash
go run ./cmd/ktctl trace \
  --endpoints http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082 \
  --trace-id "$TRACE_ID"
```

## SDKs

The public SDK entry points follow the E2B-compatible shape used by the lifecycle API.

### Python

```python
from kontinue import Client, Sandbox

client = Client(
    base_url="http://127.0.0.1:8081",
    gateway_url="http://127.0.0.1:8080",
    api_key="$KONTINUE_TENANT_TOKEN",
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

The repository also retains the flat Go client in `pkg/sdk` for Go callers that need direct control over the REST resources.

## Benchmarks

Run the lifecycle benchmark locally or on GitHub Actions to compare create-to-first-command latency, cold allocation, checkpoint recovery and fork throughput. [Profiles, commands and metrics](benchmark/README.md)

## Build and test

```bash
make build
make test
```

Go tests enable CGo for the race detector. Release binaries build with `CGO_ENABLED=0`. Rust tests cover the workspace. Linux-only code stays in `*_linux.go` or `#[cfg(target_os = "linux")]` with portable stubs for macOS.

Cross-compile Go binaries for Linux:

```bash
make build-linux-go
```

The development standards document lists the milestone gate, which includes the Rust workspace tests, `go test -race ./...`, and Linux arm64 and amd64 cross-compilation.

## Current boundaries

The implemented path covers template bake, memory-snapshot clone, exec, files, WebSocket PTY, suspend, resume, fork, and cross-node restore through MinIO. Per-request CPU and memory limits apply to the host cgroup. User processes run as uid 1000 and cannot become root through a user namespace.

Workers enforce cluster, tenant and per-sandbox egress allowlists. Cold-start tuning is ongoing. [Progress ledger](docs/PLAN.md) · [Architecture](docs/ARCHITECTURE.md) · [Template-to-sandbox path](docs/TEMPLATE_TO_SANDBOX.md) · [Development standards](docs/DEVELOPMENT_STANDARDS.md)
