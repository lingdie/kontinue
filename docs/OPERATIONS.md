# Operating Kontinue on Kubernetes

[Project](../README.md) · [Installation](../deploy/production/README.md) · [简体中文](OPERATIONS.zh.md)

## Worker maintenance

Cordon a worker with `kubectl cordon <node>` to stop new sandbox assignments and Carrier Pod provisioning there. Existing guests continue serving and can still checkpoint. A previously assigned lifecycle completes on its original worker after an API retry. To move a guest, suspend it and resume it on an eligible compatible worker. Use `kubectl uncordon <node>` to admit new work again.

Fresh placement reads the Kubernetes Node and requires Ready status, no deletion timestamp and compatible scheduling taints. The bundled Carrier tolerates `dedicated=kontinue-sandbox:NoSchedule`. If all workers are unavailable, the API returns HTTP 503 and its reconciler retries pending creations.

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

A fork inherits its source policy. To narrow one or more children, send `POST /v1/sandboxes/{id}/fork` and set `children[].egressPolicy` on those children. Explicit snapshots retain the source policy, execution generation and Carrier tier. You can restore by snapshot ID after deleting the source sandbox and its template. Older snapshots use the original template tier when available, or the default tier unless the request supplies one. Restoring with an omitted policy inherits it, requesting a broader policy still yields the intersection, and `{"allow":[]}` blocks all new outbound connections. A sandbox or snapshot response includes its stored sandbox-level rules. Each policy, including the computed intersection, supports up to 256 allow and deny entries combined and 64 ports per allow entry.

The Go, Python and TypeScript SDKs accept the policy on the same create and fork operations. If all workers lack sandbox-policy support, the restricted request returns HTTP 503 and keeps its original ID until a capable worker is available. This requirement also applies with `--require-egress-policy=false`.

To verify the lifecycle, run `python3 hack/test-sandbox-egress.py --api "$API_URL" --gateway "$GW_URL"` with `KONTINUE_TENANT_TOKEN` set. The drill starts an echo service inside its own guest. Its cluster and tenant profiles must permit TCP and UDP to Carrier addresses on ports 23841 and 23842. On a dedicated two-worker cluster, add `--move-on-resume --kubeconfig "$KUBECONFIG" --context "$CONTEXT"` to temporarily cordon the source worker and verify the restored guest on the other node.

The API defaults to `--require-egress-policy=true`. It selects workers advertising Carrier egress and requests a protected activation bound to the resource owner. If every worker is ineligible, new sandbox and template requests return HTTP 503. Their original IDs resume processing when a capable worker registers. Deploy workers and API replicas from the same release. Suspend and resume older running guests to apply the policy. For unrestricted local development, run the API with `--require-egress-policy=false` and omit the policy file on the workers.

This configuration uses the standalone gVisor driver with host networking inside the Carrier Pod's own network namespace. With `KONTINUE_HOST_NSENTER=true`, the worker needs the node PID namespace and Linux 5.6 or later with nf_tables and conntrack. The worker image supplies `ip`, `nft` and `nsenter`. The daemon verifies the CRI assignment and Pod IP, then pins the namespace through startup. It accepts both a named CNI namespace and the sandbox PID reported by CRI. Before advertising egress support, and periodically afterward, the worker installs a test filter in a disposable network namespace. A failed check withdraws readiness and protected placement until it passes. Verify the Linux packet filter in disposable namespaces with `KONTINUE_TEST_NETNS=1 go test -count=1 ./internal/egress` on a host with iproute2, util-linux, nftables, CAP_SYS_ADMIN and CAP_NET_ADMIN.

## Tenant authentication and rotation

Configure the API with `--tenant-keys-file` or `KONTINUE_TENANT_KEYS_FILE` pointing at a mounted Secret directory's `tenants.json`. The file maps each tenant name to one bearer token or a list of accepted tokens. To rotate without interrupting callers, publish both tokens, check that each API replica accepts the new token, switch clients and then remove the old token. Each replica follows atomic file replacement. Publish the whole document in one update and allow time for kubelet projection. Missing or invalid files keep tenant requests closed and fail readiness until corrected. For an intentionally unauthenticated local API, set `--allow-unauthenticated-tenants`.

## Operator trace access

The API, gateway and worker expose `GET /debug/traces` to operators. Configure a dedicated `KONTINUE_TRACE_TOKEN` or point `KONTINUE_TRACE_TOKENS_FILE` at a JSON array of bearer tokens in a mounted Secret directory. The file takes precedence. With no credential configured the endpoint returns HTTP 404. An invalid file returns 503 on trace requests. Runtime helpers publish spans through the worker’s local Unix socket.

To rotate, publish both tokens, test a read on every service instance, switch trace clients, then remove the retired token. Set `KONTINUE_TRACE_TOKEN` on the machine running `ktctl trace`. Use a protected transport such as a Kubernetes port-forward or HTTPS ingress for operator access.

## Signed file URL key rotation

Give every API replica the same signing keys. Set `KONTINUE_FILE_URL_KEYS_FILE` to a JSON array of secret strings in a mounted Secret directory. The first entry signs new URLs and all entries verify downloads and uploads. A missing or invalid file makes signed transfers, link creation and readiness return HTTP 503. For a single static key, the API also accepts `KONTINUE_FILE_URL_SECRET`.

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

## Sandbox forks on Kubernetes

Use an `Idempotency-Key` when retrying `POST /v1/sandboxes/{id}/fork` after a disconnected request. The API returns the original branch identities. Each new fork records one `sandbox.forked` event for matching subscriptions, including after API recovery. Receivers can deduplicate delivery attempts by event ID. For an upgrade from the earlier fork notification handler, finish in-flight forks and switch all API replicas before resuming fork traffic.

The API accepts up to 64 children per new fork by default. Set `--max-fork-children` to change that limit. A request over the limit receives HTTP 422 before reserving names or capturing the parent. Lowering the limit preserves accepted operations and their keyed retries. Each API replica dispatches up to eight branch workers across concurrent fork requests. Set `--fork-parallelism` to tune that concurrency for the available worker capacity.

## Shared sandbox volumes on Kubernetes

Mount the shared filesystem at the same path on every worker and in the daemon, then run the cross-node volume workload against the API and gateway. It exercises simultaneous writers, atomic rename, file and directory sync, numeric ownership and read-only enforcement. [Shared volume qualification](./SHARED_VOLUMES.md)

## Control-plane store configuration

Set `POSTGRES_DSN` on the API and configure the same Redis catalog on the API, gateway and workers. Each service checks for required endpoints before starting. The API’s `/readyz` checks PostgreSQL and Redis. The gateway and workers check Redis. Their `/healthz` endpoints report process liveness independently. Use `--allow-in-memory-stores` only for local development that can discard state on process exit. Each process has its own in-memory catalog.

Point each service at the current writer. PostgreSQL readiness checks recovery mode and the transaction's read-only setting. For a multi-host PostgreSQL DSN, set `target_session_attrs=read-write` so pgx selects a writable server when opening metadata and advisory-lock connections. During failover, fence the former writer and close its client connections before routing traffic to the promoted server.

Redis readiness reads the primary role and replication history ID through a Lua script using `INFO replication`, and sends a conditional `SET ... XX` on the reserved key `kt:readiness:writer` in one round trip. Grant the catalog identity access to `INFO` alongside its normal scripting and data commands. Leave the probe key absent. A healthy probe creates no key. After promotion, routing requires a fresh worker ownership report on the new primary. A replica, a denied write or an unreachable dependency makes the affected service return HTTP 503.

## Redis connections on Kubernetes

The API server, gateway and worker accept `REDIS_URL` (for example `rediss://redis.example.internal:6379/0`) or the existing `REDIS_ADDR=host:port`. An explicit `--redis-addr` takes precedence, followed by `REDIS_URL` and `REDIS_ADDR`. Provide ACL credentials through `REDIS_USERNAME` and `REDIS_PASSWORD`, or through a Secret containing the connection URL.

Use `rediss://` for TLS. The client verifies the server hostname with the system trust store or a PEM bundle mounted at `REDIS_CA_FILE`. For mutual TLS, mount both `REDIS_CLIENT_CERT_FILE` and `REDIS_CLIENT_KEY_FILE`. A legacy host:port endpoint also enables TLS when given CA or client certificate files. Roll out the services after rotating these files.

## Checkpoint TLS on Kubernetes

The API server verifies kubelet serving certificates by default when it sends a checkpoint request to the worker IP. Mount the kubelet serving CA bundle and set `KUBELET_CA_FILE` or `--kubelet-ca-file` when your cluster uses a dedicated signer. The certificate must include the advertised worker IP in its subject alternative names. Without an explicit file, the API uses the mounted service-account CA in Kubernetes or the system trust store outside the cluster. The service-account token is read for each request so projected token rotation takes effect.

The API service account can get, create and delete Carrier Pods in `kontinue-sandboxes`, read individual Nodes and create `nodes/checkpoint`. When changing `--carrier-namespace`, install the Carrier Role and RoleBinding in that namespace. The bundled permissions were verified on Kubernetes v1.37 with webhook kubelet authorization. Check the kubelet authorization mapping when qualifying a different distribution or version. Older mappings that authorize checkpoint requests through `nodes/proxy` require a separate operator decision because that permission covers other kubelet endpoints.

The bundled Kind deployment explicitly enables `--kubelet-insecure-tls=true` for its local self-signed kubelets. Omit that development flag in a production deployment.
