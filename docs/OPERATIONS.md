# Operating Kontinue on Kubernetes

[Project](../README.md) · [Installation](../deploy/production/README.md) · [简体中文](OPERATIONS.zh.md)

## Development releases

Deploy the control plane, workers, runtime and SDKs from the same revision. PostgreSQL records a digest of the schema when initializing an empty database. A different schema requires a fresh database. Startup never migrates or resets existing data. Keep the previous deployment and its storage intact if you need its snapshots. Use separate Redis, object storage and worker state for a fresh installation.

## Worker maintenance

Cordon a worker with `kubectl cordon <node>` to stop new sandbox assignments and Carrier Pod provisioning there. Existing guests continue serving and can still checkpoint. A previously assigned lifecycle completes on its original worker after an API retry. To move a guest, suspend it and resume it on an eligible compatible worker. Use `kubectl uncordon <node>` to admit new work again.

Fresh placement reads the Kubernetes Node and requires Ready status, no deletion timestamp and compatible scheduling taints. The bundled Carrier tolerates `dedicated=kontinue-sandbox:NoSchedule`. If all workers are unavailable, the API returns HTTP 503 and its reconciler retries pending creations.

### Inspect worker Arena usage

Run the matching `ktctl arena-usage` binary on the worker. This read-only scan expects real `cas` and `views` directories under the local root, which defaults to `/var/lib/kontinue-arena`. Adjust the example limits to the worker's storage budget.

```sh
ktctl arena-usage --root /var/lib/kontinue-arena --max-bytes 10737418240 --max-inodes 100000 --sample 5
```

The JSON groups downloaded pages, captured chunks, snapshots, views, raw captures, ownership claims, release records, base images and other entries. Each group has allocated bytes, logical bytes for regular files and inode counts including directories. The walk skips symlink targets and counts hard-linked files in the first group encountered. When `skippedMounts` is nonzero, totals exclude those other devices. Files can change during a walk. Retry traversal errors when the worker is idle.

Exceeding either nonzero limit prints `overBudget: true` in the report and exits nonzero. Both limits default to disabled. `cacheCandidates` counts downloaded pages and `captureCandidates` counts locally captured chunks. Both require canonical names, valid sizes and a single link. `emptyCaptureShards` counts empty four-digit hexadecimal directories under the captured chunk root. Views, pending claims, raw captures or skipped mounts suppress these estimates. `--sample` lists up to 100 relative paths per file class in `sample` and `captureSample` and defaults to zero. The estimate cannot establish remote availability. Never delete files based on this list. The command leaves storage and scheduling unchanged.

### Pause new placement at an Arena watermark

Measure representative usage first and leave room for concurrent writes, checkpoint publication, logs and other processes on the worker. Configure `--arena-max-bytes` and `--arena-max-inodes` on `kontinued` or use the Helm example below. Each limit defaults to zero, which disables it independently. Enabled budgets require the default `/var/lib/kontinue-arena/cas` and `/var/lib/kontinue-arena/views` paths. Set the flags only on the worker daemon.

```yaml
worker:
  arenaMaxBytes: 10737418240
  arenaMaxInodes: 100000
```

A worker scans every 15 seconds. It reports `arenaPressure=true` in its five-second heartbeat when either enabled limit is exceeded, before the first sample, after a scan failure or when a valid measurement is more than 45 seconds old. The scan excludes virtual mounts under views. Other devices make the scan incomplete and pause placement. This is admission control. Sampling lag and concurrent work already in progress can push actual usage above the limit.

- Placement selects other compatible workers. Speculative Carrier refill, prepared guest builds and prewarm broadcasts pause on pressured workers. The runtime catalog rechecks pressure when reserving a slot or recording a cold request. With no capacity, the API returns HTTP 503 and `capacity_unavailable`. Retry with the same idempotency key. Existing reservations, submitted dedicated Pods, commands, checkpoints and cleanup can proceed.
- While over budget and free of views, claims, raw captures and skipped mounts, the worker checks up to 16 downloaded pages per sweep. It reads each remote object, verifies its length and BLAKE3 digest, confirms durability and rescans local usage. It rechecks file identity and link count under the cache writer lock. Missing or corrupt remote copies leave local pages intact. Later sweeps move on to other pages. On restart the worker measures what remains.
- If no download was reclaimed, an idle worker can remove up to 16 empty shard directories or check up to 16 captured chunks in `cas/cas/chunks/` under the Arena root. The worker checks local content and repeats the remote length, digest and durability checks before removing a duplicate. The HTTP backend relies on the store's durability guarantee for committed objects. A subsequent restore may need object storage. A later scan can remove empty directories left by an interrupted sweep.
- A remote GET returning 404 starts a separate check for captured chunks. The worker sends the hashes in its heartbeat. The API locks the snapshot set, checks for pending publications and verifies every surviving manifest against metadata across tenants. This runs even when remote GC has no candidates. The API returns only hashes absent from the live set over the control RPC. An incomplete mark or failed delivery leaves the chunks in place.
- Approval expires after one minute from proposal creation. It applies once, to the proposed files on that worker. The worker checks for another 404, unchanged file identity, valid local content, continued pressure and absence of active owners. Ingest, checkpoint recovery, restore preparation and worker restart invalidate the proposal. Transport errors and corrupt objects never count as proof of absence.
- When either budget is enabled, a worker also proposes up to 16 local snapshot directories and 128 release records per batch, even below the watermark. The API can approve a subset through the authenticated control RPC. Approval is single-use and expires after one minute. Restart discards pending approvals. Disabled budgets retain these files.
- A running sandbox can share its worker with this cleanup. The worker matches every durable claim against a verified active execution and checks view paths, devices, inodes and mount types. It skips the contents of ArenaFS mounts. An unmatched view, pending journal write, raw capture or unresolved execution defers cleanup. The worker rechecks ownership after external reads and protects live Pod UIDs, release keys, checkpoint results and pending checkpoint targets and parents. Downloaded pages and captured chunks still require an idle worker for budget eviction.
- For a snapshot, the original database must have a permanently reserved, published name and no snapshot row. Publication inserts the row and marks the name published in the same transaction. An unknown name, pending write, live snapshot or superseded row awaiting remote GC stays local. The worker requires a missing remote manifest, validates the local manifest and rechecks file identities. Only known artifacts are unlinked, then the manifest and empty directory. An interrupted sweep can resume with a partial directory.
- Release receipts and Pod retirement fences have a two-minute minimum age. The API checks the Carrier namespace including terminating Pods, plus current slots, pending placements and template builders across tenants. A receipt needed for release replay remains protected even if its Pod is gone. The node also checks the unfiltered CRI inventory and rechecks ownership and file identity before unlinking. New activations must still confirm the original physical Carrier. Missing UID, uncertain ownership, unavailable inventory, shared links or malformed records prevent cleanup. The API's separate 24-hour sandbox deletion receipt is unchanged.
- Keep worker disks paired with their original metadata database, Carrier namespace and object store. The global check depends on a complete catalog. These sweeps preserve base images and unknown files. The low-space cache collector runs separately. Continuously busy workers or protected data alone can keep admission paused. Inspect usage and storage availability before expanding capacity or moving workloads. Placement resumes after an in-budget sample and heartbeat.

**[Resident sandbox drill](../benchmark/README.md#retirement-with-a-resident-sandbox) on 2026-12-19.** Two arm64 Kind workers shared a 12-CPU, 11.7 GiB VM, with 192 MiB and 4,200 inodes per worker as watermarks. Each run kept one sandbox active and completed four rounds of two concurrent suspend/resume/delete jobs without failures. Four of eight jobs started on the resident worker in each run. On `f941141`, that worker still had four retired snapshot directories and 28 release records after 185 seconds, including 12 pre-existing records. With owner checks, the first zero counts were observed at 30.5 seconds for directories and 152.2 seconds for all 30 records, including 14 pre-existing ones. Samples were about ten seconds apart, starting after the jobs were deleted. The resident execution, process marker and live template survived. This short drill does not measure sustained saturation.

**Drill on 2026-12-17.** The dedicated two-worker arm64 Kind deployment used 1 GiB and 60,000 inodes per worker. One pressured worker redirected placement to its peer. With both over budget, a new request returned 503. Both existing guests executed commands and create replays returned the same executions. After releasing space, the refused request succeeded with the same key. A separate MinIO interruption preserved all twenty 2 MiB downloads under pressure. Once connectivity returned, the worker reclaimed 16 pages. Restarting its `kontinued` reclaimed the remaining four and reopened admission. Byte and inode counts for captures, snapshots and release records remained unchanged.

**Captured chunk drill on 2026-12-17.** With the same limits on two dedicated arm64 Kind workers, a live template and retired snapshots left six remote-backed chunks and three orphans, totaling 13,070,336 allocated bytes locally. Both workers were placed under pressure. Repeated sweeps reclaimed all nine local files and the empty shard directories, including nine directories from a previous run. Local snapshot and release record counts and sizes were unchanged. The same remote objects remained present or absent. With the origin still under pressure, the peer restored the template through `L3_ARENAFS` and delivered one verified repair artifact with no cleanup errors. Both workers accepted placement again after pressure cleared.

A separate fault test used a disposable bucket. We backed up and verified one live template chunk, removed its remote object and added 20 unreferenced local chunks of 2 MiB each. We restarted the origin daemon during review. It reclaimed the 20 orphans and five verified replicas. The sole local copy of the referenced chunk survived an additional sweep and matched the backup byte for byte. After we restored and verified the remote object, the node reclaimed the final replica and empty directories. Admission resumed after the pressure fixture was removed.

## Carrier egress on Kubernetes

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

A fork inherits its source policy. To narrow one or more children, send `POST /v1/sandboxes/{id}/fork` and set `children[].egressPolicy` on those children. Explicit snapshots retain the source policy, execution generation and Carrier tier. You can restore by snapshot ID after deleting the source sandbox and its template. A restore by snapshot ID uses the recorded Carrier tier unless the request specifies a tier. Restoring with an omitted policy inherits it, requesting a broader policy still yields the intersection, and `{"allow":[]}` blocks all new outbound connections. A sandbox or snapshot response includes its stored sandbox-level rules. Each policy, including the computed intersection, supports up to 256 allow and deny entries combined and 64 ports per allow entry.

The Go, Python and TypeScript SDKs accept the policy on the same create and fork operations. If all workers lack sandbox-policy support, the restricted request returns HTTP 503 and keeps its original ID until a capable worker is available. This requirement also applies with `--require-egress-policy=false`.

To verify the lifecycle, run `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` with `KONTINUE_TENANT_TOKEN` set. The drill starts an echo service inside its own guest. Its cluster and tenant profiles must permit TCP and UDP to Carrier addresses on ports 23841 and 23842. On a dedicated two-worker cluster, add `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"` to temporarily cordon the source worker and verify the restored guest on the other node.

The API defaults to `--require-egress-policy=true`. It selects workers advertising Carrier egress and requests a protected activation bound to the resource owner. If every worker is ineligible, new sandbox and template requests return HTTP 503. Their original IDs resume processing when a capable worker registers. Deploy workers and API replicas from the same release. Suspend and resume older running guests to apply the policy. For unrestricted local development, run the API with `--require-egress-policy=false` and omit the policy file on the workers.

This configuration uses the standalone gVisor driver with host networking inside the Carrier Pod's own network namespace. With `KONTINUE_HOST_NSENTER=true`, the worker needs the node PID namespace and Linux 5.6 or later with nf_tables and conntrack. The worker image supplies `ip`, `nft` and `nsenter`. The daemon verifies the CRI assignment and Pod IP, then pins the namespace through startup. It accepts both a named CNI namespace and the sandbox PID reported by CRI. Before advertising egress support, and periodically afterward, the worker installs a test filter in a disposable network namespace. A failed check withdraws readiness and protected placement until it passes. Verify the Linux packet filter in disposable namespaces with `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` on a host with iproute2, util-linux, nftables, CAP_SYS_ADMIN and CAP_NET_ADMIN.

## Tenant authentication and rotation

Configure the API with `--tenant-keys-file` or `KONTINUE_TENANT_KEYS_FILE` pointing at a mounted Secret directory's `tenants.json`. The file maps each tenant name to a nonempty JSON array of accepted tokens. To rotate without interrupting callers, publish both tokens, check that each API replica accepts the new token, switch clients and then remove the old token. Each replica follows atomic file replacement. Publish the whole document in one update and allow time for kubelet projection. Missing or invalid files keep tenant requests closed and fail readiness until corrected. For an intentionally unauthenticated local API, set `--allow-unauthenticated-tenants`.

## Operator trace access

The API, gateway and worker expose `GET /debug/traces` to operators. Configure a dedicated `KONTINUE_TRACE_TOKEN` or point `KONTINUE_TRACE_TOKENS_FILE` at a JSON array of bearer tokens in a mounted Secret directory. The file takes precedence. With no credential configured the endpoint returns HTTP 404. An invalid file returns 503 on trace requests. Runtime helpers publish spans through the worker’s local Unix socket.

To rotate, publish both tokens, test a read on every service instance, switch trace clients, then remove the retired token. Set `KONTINUE_TRACE_TOKEN` on the machine running `ktctl trace`. Use a protected transport such as a Kubernetes port-forward or HTTPS ingress for operator access.

## Carrier capacity and latency

Scrape `GET /debug/carrier-metrics` on each API and worker using the operator token described above. The CRI shim serves the same path only on its local admin socket. These endpoints return Prometheus text. Keep them off tenant ingress.

- API gauges `kontinue_carrier_idle` (default tier), `kontinue_carrier_spares_starting` (all tiers) and `kontinue_carrier_cold_requests` describe shared state by node. Take the maximum across replicas. Cold demand includes the brief handoff between reservation and durable placement, and abandoned intents expire after 45 seconds.
- Sum increases in `kontinue_carrier_allocations_total` across API replicas by allocation. See [allocation paths](TEMPLATE_TO_SANDBOX.md). The counter advances after the placement is saved, before activation, and may miss a crash at that boundary.
- `kontinue_carrier_refill_seconds` measures the interval from the leader first observing a deficit to observing the target again. Redis holds the start across leader changes for up to a day. Short dips between observations can be missed.
- Worker histogram `kontinue_carrier_submit_to_publication_seconds` measures submission to first publication. Keep API and worker clocks synchronized. Discovery skips preexisting Pods after worker restart and negative intervals.
- Shim histograms `kontinue_carrier_run_pod_sandbox_seconds` and `kontinue_carrier_run_pod_sandbox_failure_seconds` separate successful and failed upstream CRI calls for Carrier Pods. On Kind, query with `curl --unix-socket /run/kontinue/cri-shim-admin.sock http://localhost/debug/carrier-metrics`.

For latency percentiles, sum bucket rates by `le` before applying `histogram_quantile`. Restarting a process resets its counters. Allow Redis publish and subscribe on `kt:pool:changed` for timely refill. A missed notification is repaired by the periodic sweep. Deploy API and workers together with the current Redis catalog format and install the matching host shim.

### Per-node Carrier targets

Install the [SandboxPool CRD](../deploy/production/crds/kontinue.sh_sandboxpools.yaml) and update the [Carrier manager role](../deploy/00-namespace-rbac.yaml) before upgrading the API. Grant policy writes only to capacity operators. Apply the [example](../examples/sandboxpool.yaml) in the Carrier namespace to keep eight idle default-tier Carriers on each matching worker.

Every five seconds the leader reads policies in the same namespace as the Carrier Pods. Omitting `--carrier-namespace` or passing an empty string selects `default` for both.

A worker must match every label in a selector. Omitting the selector matches all workers. The largest matching target includes the burst buffer. Workers without a match use `--min-idle-slots` plus `--idle-burst-buffer`, including when the CRD is absent. Other policy read failures pause background refill until a successful refresh. Cached policies expire after one sweep interval. If they expire during a batch of slot events, the controller retries unfinished nodes after refreshing the policies.

Zero stops scheduled and event-driven top-ups. Lowering a target lets existing Pods drain through use. Cold allocations and placement stay independent. The controller counts starting spares against the target and respects both refill limits. Before submitting a spare it checks Kubernetes eligibility and the worker heartbeat.

## Signed file URL key rotation

Give every API replica the same signing keys. Set `KONTINUE_FILE_URL_KEYS_FILE` to a JSON array of secret strings in a mounted Secret directory. The first entry signs new URLs and all entries verify downloads and uploads. A missing or invalid file makes signed transfers, link creation and readiness return HTTP 503.

To migrate existing links, put the current secret first. Publish `["old", "new"]` with the real key values, verify projection on every replica, then publish `["new", "old"]`. Wait one hour after the last replica switches signers for all old links to expire, then remove the old key. Removing a compromised key immediately revokes its links as each replica receives the update.

## Worker RPC identities on Kubernetes

The API server, worker daemon and host CRI shim require mutual TLS for worker RPCs. On each process set `NODE_RPC_CA_FILE`, `NODE_RPC_CERT_FILE` and `NODE_RPC_KEY_FILE` to mounted PEM files. Issue the three workload identities under a dedicated RPC CA. Each certificate carries exactly one URI subject alternative name.

| Workload | URI SAN | Certificate usage and permissions |
| --- | --- | --- |
| API server | `spiffe://kontinue.internal/apiserver` | Client authentication. Manages slots, prepares checkpoints and reads their results. |
| Worker | `spiffe://kontinue.internal/worker/<node-name>` | Server and client authentication. Serves its own node endpoint and reads manifests and chunks from worker peers. |
| CRI shim | `spiffe://kontinue.internal/cri-shim/<node-name>` | Client authentication. Executes prepared kubelet checkpoints on its own worker. |

Use the Kubernetes node name for both worker and shim (`NODE_NAME` or `--node-id`). The worker certificate also needs an IP or DNS SAN for the advertised RPC address and an IP SAN for `127.0.0.1` when the local shim connects through loopback. Provision each node with its own worker and shim keys. Clients verify both the destination address and the assigned worker identity.

The services reload leaf certificates at each new handshake and drain long-lived connections after five minutes. Roll out a CA change with an overlapping trust bundle before replacing certificates. Local Kind manifests and the Kind shim setup explicitly enable `--node-rpc-insecure=true` for development.

## Private snapshot storage on Kubernetes

Set `CAS_HTTP_URL` on the API server and workers to the HTTPS URL of the bucket or prefix (for example `https://minio.example.internal/kontinue`). Set `CAS_S3_REGION` to the bucket region to enable S3 Signature Version 4 for checkpoints, restores and garbage collection. Mount a PEM bundle at `CAS_CA_FILE` for an internal certificate authority. The gateway does not access the bucket.

The AWS SDK resolves signing credentials for each request through its credential cache. Supply a workload identity or inject `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`. The worker needs to read and write objects. The API needs to read and delete objects. Grant scoped `s3:ListBucket` so a missing key returns 404 for existence checks. Existing HTTP endpoints can use `CAS_AUTH_TOKEN` for bearer authentication. The bundled Kind manifest uses an anonymous development bucket.

For a rotating bucket account, set `CAS_S3_CREDENTIALS_FILE` to a file in a mounted Secret directory and set `CAS_S3_REGION`. Supply one JSON object containing `AccessKeyId`, `SecretAccessKey`, and optionally `SessionToken` and RFC 3339 `Expiration`. The API, workers and `ktctl` use the newly projected file on the next signed request. A missing, invalid or expired credential fails the request before transmission. Grant the replacement account the required bucket permissions, publish the entire credential document atomically, confirm projection on all clients, then revoke the old account. Mount the directory so Kubernetes can replace the file.

Clients can set `snapshotId` on `POST /v1/sandboxes/{id}/snapshots` to retry a capture. A running execution reusing its own name receives the original published snapshot. Other executions and captures using retired names receive HTTP 409. A pending capture resumes after API replacement and holds off suspend and fork until publication. PostgreSQL retains one name claim per capture after garbage collection.

When upgrading an installation that predates snapshot name claims, drain checkpoint-producing requests and allow pending captures to finish. Stop the old API replicas before allowing the upgraded replicas to publish to the same bucket. Existing snapshot records remain readable and restorable.

After restoring PostgreSQL and the bucket, run `ktctl verify-snapshots` to read and checksum the checkpoint artifacts and memory chunks referenced by the restored metadata. The cross-cluster drill also verifies live guest memory, volume data and existing credentials. [Disaster recovery procedure](./DISASTER_RECOVERY.md)

## SDK retries, previews and command status

The Go, Python and TypeScript SDKs generate one `Idempotency-Key` for each create or fork call and reuse it for automatic retries. For a retry across calls, pass the same key and request parameters. Unkeyed writes are sent once. See the [SDK examples](../sdk/README.md#retries-and-fork-volumes).

For a Gateway on `localhost` or `127.0.0.1`, use the SDK host helper and append the application path. The Gateway strips the `/<port>-<sandbox-id>` prefix and checks the sandbox token before forwarding the request.

Command timeouts return exit code 124 and `timedOut: true` (Python `timed_out`), including in process logs and streaming exit events. A program can exit with 124 on its own, so check the flag. A Unix signal produces exit code 128 plus the signal number. Allow time for provisioning and capture in addition to the 120-second template warmup budget. A shorter caller deadline still applies.

## Sandbox forks on Kubernetes

Omitting a child's `volumes` inherits the parent's mounts. An empty array removes all inherited mounts. A nonempty array replaces them. After a failed suspend or live fork, the control plane retains the pending capture until the worker confirms release. Late publication from that execution is rejected.

Use an `Idempotency-Key` when retrying `POST /v1/sandboxes/{id}/fork` after a disconnected request. The API returns the original branch identities. Each new fork records one `sandbox.forked` event for matching subscriptions, including after API recovery. Receivers can deduplicate delivery attempts by event ID.

The API accepts up to 64 children per new fork by default. Set `--max-fork-children` to change that limit. A request over the limit receives HTTP 422 before reserving names or capturing the parent. Lowering the limit preserves accepted operations and their keyed retries. Each API replica dispatches up to eight branch workers across concurrent fork requests. Set `--fork-parallelism` to tune that concurrency for the available worker capacity.

## Shared sandbox volumes on Kubernetes

Mount the shared filesystem at the same path on every worker and in the daemon, then run the cross-node volume workload against the API and gateway. It exercises simultaneous writers, atomic rename, file and directory sync, numeric ownership and read-only enforcement. [Shared volume qualification](./SHARED_VOLUMES.md)

## Control-plane store configuration

Set `POSTGRES_DSN` on the API and configure the same Redis catalog on the API, gateway and workers. Each service checks for required endpoints before starting. The API’s `/readyz` checks PostgreSQL and Redis. The gateway and workers check Redis. Their `/healthz` endpoints report process liveness independently. Use `--allow-in-memory-stores` only for local development that can discard state on process exit. Each process has its own in-memory catalog.

Point each service at the current writer. PostgreSQL readiness checks recovery mode and the transaction's read-only setting. For a multi-host PostgreSQL DSN, set `target_session_attrs=read-write` so pgx selects a writable server when opening metadata and advisory-lock connections. During failover, fence the former writer and close its client connections before routing traffic to the promoted server.

Redis readiness reads the primary role and replication history ID through a Lua script using `INFO replication`, and sends a conditional `SET ... XX` on the reserved key `kt:readiness:writer` in one round trip. Grant the catalog identity access to `INFO` alongside its normal scripting and data commands. Leave the probe key absent. A healthy probe creates no key. After promotion, routing requires a fresh worker ownership report on the new primary. A replica, a denied write or an unreachable dependency makes the affected service return HTTP 503.

## Redis connections on Kubernetes

Set `REDIS_URL` on the API server, gateway and worker. Use a connection URL such as `rediss://redis.example.internal:6379/0`. The `--redis-url` flag overrides the environment. Provide ACL credentials through `REDIS_USERNAME` and `REDIS_PASSWORD`, or through a Secret containing the connection URL.

Use `rediss://` for TLS. The client verifies the server hostname with the system trust store or a PEM bundle mounted at `REDIS_CA_FILE`. For mutual TLS, mount both `REDIS_CLIENT_CERT_FILE` and `REDIS_CLIENT_KEY_FILE`. A legacy host:port endpoint also enables TLS when given CA or client certificate files. Roll out the services after rotating these files.

## Checkpoint TLS on Kubernetes

The API server verifies kubelet serving certificates by default when it sends a checkpoint request to the worker IP. Mount the kubelet serving CA bundle and set `KUBELET_CA_FILE` or `--kubelet-ca-file` when your cluster uses a dedicated signer. The certificate must include the advertised worker IP in its subject alternative names. Without an explicit file, the API uses the mounted service-account CA in Kubernetes or the system trust store outside the cluster. The service-account token is read for each request so projected token rotation takes effect.

The API service account can get, create and delete Carrier Pods in `kontinue-sandboxes`, read individual Nodes and create `nodes/checkpoint`. When changing `--carrier-namespace`, install the Carrier Role and RoleBinding in that namespace. The bundled permissions were verified on Kubernetes v1.37 with webhook kubelet authorization. Check the kubelet authorization mapping when qualifying a different distribution or version. Older mappings that authorize checkpoint requests through `nodes/proxy` require a separate operator decision because that permission covers other kubelet endpoints.

The bundled Kind deployment explicitly enables `--kubelet-insecure-tls=true` for its local self-signed kubelets. Omit that development flag in a production deployment.
