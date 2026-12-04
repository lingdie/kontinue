# Install Kontinue on Kubernetes

This Helm chart runs the API and gateway behind HTTPS ClusterIP Services and runs separate privileged controller and ArenaFS paging Pods on each prepared worker. Use one release in `kontinue-system`. Carrier Pods run in `kontinue-sandboxes`. The platform owns the namespaces, runtime, databases, bucket, shared filesystem and credentials independently of the release.

## Prepare the cluster

From the repository root, select the intended kubectl context and apply the runtime class and service account permissions.

```sh
kubectl apply -f deploy/00-namespace-rbac.yaml -f deploy/01-runtimeclass.yaml
```

Prepare each Linux sandbox worker before setting its `kontinue.sh/memory-ckpt-ready=true` label.

- Install compatible versions of gVisor, the containerd runsc shim, `kontinue-cri-shim`, `/usr/local/bin/kontinue-runsc` and `/usr/local/bin/kontinue-arena-helper`. Configure containerd's `kontinue-gvisor` handler and point kubelet's CRI endpoint at `unix:///run/kontinue/cri.sock`. The shim forwards to `/run/containerd/containerd.sock` and connects to the local daemon at `127.0.0.1:9090`. Enable kubelet checkpoint support with webhook authorization. Its serving certificate needs an IP SAN for the worker address.
- Issue a separate certificate and private key for each worker and for its CRI shim. Put the worker's `tls.crt` and `tls.key` under `worker.rpcIdentityDirectory`. Configure the host shim with its own `NODE_RPC_CA_FILE`, `NODE_RPC_CERT_FILE`, `NODE_RPC_KEY_FILE` and the Kubernetes `NODE_NAME`. The worker certificate needs both the advertised address and the loopback IP in its SANs in addition to its workload URI. [RPC identities and usages](../../docs/OPERATIONS.md#worker-rpc-identities-on-kubernetes)
- Provide `/dev/fuse`, nf_tables, conntrack, `/run/kontinue`, tmpfs at `/run/kontinue-arena/l1-tmpfs` and local storage with shared mount propagation for `/var/lib/kontinue-arena`. The daemon requires host PID and network namespaces. Restrict access to these nodes and their management ports. The node serves HTTPS health checks and operator traces on port 8082 using its worker serving certificate. Trust the node RPC CA and use an address in that certificate when collecting traces. The mutual-TLS node RPC port is 9090.
- Set the L1 tmpfs size within the worker memory budget. The worker checks available blocks and inodes before prewarming a template. Under pressure it evicts the least recently used idle pins. Active restore views retain their hardlinks across controller restarts. If the pinned working set leaves insufficient space, the snapshot stays available through the lower storage tiers.
- Size local storage for active restore views, checkpoint staging and locally captured objects. Budget space for concurrent runtime images and their staged copies. Once a capture has a durable local receipt, the worker releases its raw images even if the object store is unavailable. Workers keep replaceable peer and object-store downloads under `/var/lib/kontinue-arena/cas/page-cache`. A dedicated filesystem mounted there before worker startup limits their total disk usage. On the cache filesystem, the worker starts reclaiming pages when available blocks or inodes fall below roughly 10% and aims to recover 20% headroom. The collector leaves captured objects, journals and active views in place. [Disk pressure and recovery drill](../../docs/NODE_RECOVERY.md#downloaded-page-cache)
- Mount the same read/write filesystem at `worker.sharedVolumeRoot` on every eligible node and make this mount persistent across reboots. Provision a regular file named `.kontinue-volume-store` at the root of that filesystem. Write one unique, stable lowercase DNS label, such as a generated UUID, followed by a newline. Set `worker.volumeStoreID` to the same value. Create this marker once on the mounted storage and include it in backups. Verify the export from each worker before labeling it. The node's Linux userland must provide `unshare`, `mount` and `sh` for the private bind mounts used during guest start and restore. Use the cross-node workload to verify guest writes, atomic rename, ownership and permissions on the chosen filesystem. [Shared volume qualification](../../docs/SHARED_VOLUMES.md)
- Use the four platform image digests from a build matching this chart and the architectures in the cluster. [Image names and build workflow](../../build/README.md) The API also needs a guest base image containing `ktd` available to the worker runtime. Configure private pull credentials for chart workloads through `imagePullSecrets`. Configure Carrier image pulls on the default ServiceAccount in `kontinue-sandboxes` or through the node's registry integration. [Guest and Carrier images](../../build/README.md)

Provide a writable PostgreSQL database and Redis primary with TLS. Ensure the database user can create and migrate the Kontinue schema. Set Redis ACLs for Kontinue's catalog and its writer/readiness checks. Workers use `SET` with expiry and `GETRANGE` on `kt:prefetch:*` to share optional ArenaFS read-ahead hints. The local hint cache also works when Redis cannot serve these keys. Give the API and workers access to a private S3-compatible bucket or prefix. The worker writes and reads checkpoint objects, and the API reads and collects them. [Database failover drills](../../docs/DISASTER_RECOVERY.md) · [Snapshot storage permissions](../../docs/OPERATIONS.md#private-snapshot-storage-on-kubernetes)

## Configure credentials

Create these objects in `kontinue-system` using the site's secret and certificate provisioning system. Values files contain object names and public endpoints. The names below are the defaults.

| Object | Required contents |
| --- | --- |
| ConfigMap `kontinue-trust` | PEM CA bundles named `postgres.crt`, `redis.crt`, `s3.crt`, `api.crt`, `node-rpc.crt` and `kubelet.crt`. |
| Secrets `kontinue-postgres-client`, `kontinue-redis-client` | Each has `username` and `password`. The Redis URL identifies the host, port and database. |
| Secret named by `redis.clientTLSSecret` | `tls.crt` and `tls.key` when Redis requires a client certificate. |
| Secret `kontinue-api-tls` | `tls.crt` with its serving chain and matching `tls.key`. Include DNS SAN `kontinue-apiserver` for gateway calls and any names used by API clients. |
| Secret `kontinue-gateway-tls` | `tls.crt` with its serving chain and matching `tls.key`. Include the names used by gateway clients or an upstream proxy. |
| Secret `kontinue-api-rpc` | `tls.crt` and `tls.key` with client usage and URI SAN `spiffe://kontinue.internal/apiserver`. |
| Secret `kontinue-tenants` | `tenants.json` maps tenant names to bearer tokens or lists of accepted tokens. |
| Secret `kontinue-signing` | `keys.json` contains a JSON array of signing secrets. The first signs new file URLs and all entries verify them. |
| Secret `kontinue-traces` | `tokens.json` contains a JSON array of operator trace tokens. |
| Secret `kontinue-object-store` | `credentials.json` contains `AccessKeyId`, `SecretAccessKey` and optionally `SessionToken` and `Expiration`. An empty `s3.credentialsSecret` uses the AWS SDK credential chain. Configure and test that identity on both the API and worker if using this option. |

Serving certificate replacements take effect on new TLS handshakes after kubelet projects the Secret. Mounts include the whole Secret directory. Roll out new trust bundles with overlapping CAs before switching issuers. Restart affected workloads to pick up changed trust roots and database login environment variables. [Tenant rotation](../../docs/OPERATIONS.md#tenant-authentication-and-rotation) · [Signing key rotation](../../docs/OPERATIONS.md#signed-file-url-key-rotation)

## Install and verify

Set the following in a site values file. Substitute the actual 64-character hexadecimal OCI digest for each placeholder. Substitute the volume store identifier written to the export. Set `s3.region` to the bucket's signing region.

```yaml
images:
  apiserver: ghcr.io/lingdie/kontinue/kontinue-apiserver@sha256:<digest>
  gateway: ghcr.io/lingdie/kontinue/kontinue-gateway@sha256:<digest>
  worker: ghcr.io/lingdie/kontinue/kontinued@sha256:<digest>
  carrier: ghcr.io/lingdie/kontinue/carrier@sha256:<digest>
worker:
  volumeStoreID: <identifier-from-the-mounted-filesystem>
postgres:
  host: postgres-writer.example.internal
  database: kontinue
redis:
  url: rediss://redis-writer.example.internal:6379/0
s3:
  url: https://storage.example.internal/kontinue-snapshots
  region: us-east-1
```

```sh
helm lint --strict deploy/production -f site.yaml
helm template kontinue deploy/production -n kontinue-system -f site.yaml |
  kubectl -n kontinue-system apply --dry-run=server -f -
helm upgrade --install kontinue deploy/production -n kontinue-system -f site.yaml --wait --timeout 10m
kubectl -n kontinue-system get deploy,daemonset,poddisruptionbudget,pods
```

Compare each DaemonSet's desired and ready counts with the number of prepared nodes. Check `/readyz` on the API at port 8081 and on the gateway at port 8080 using HTTPS and the corresponding serving CA. The default is two replicas of each. Pods prefer different hostnames and each disruption budget permits one unavailable replica. Configure external routing with HTTPS upstreams and certificate name verification. Size replica counts, resource requests, worker storage and placement for the actual workload.

### Pre-restore a frequently used golden snapshot

Set `worker.preparedGuests.count` to the desired number of frozen guests per node and supply the published golden memory snapshot's `snapshotID` and `manifestDigest` under `worker.preparedGuests`. Use the template API's `goldenSnapshotId` and the matching publication's `kt_snapshots.manifest_digest` from the control-plane catalog when preparing the deployment values. The default count is zero. Pin the golden snapshot in each eligible worker's L1 arena. Reconfigure the snapshot ID and digest together when publishing a new template version.

Each worker uses up to two background restores and gives foreground activations priority. An idle guest occupies runtime memory and a private view until the API reserves its Carrier. The worker applies the execution's network policy, rotates identity and credentials, and thaws the guest on assignment. Explicit quotas, mounted volumes and requests for other snapshots follow ordinary activation. Inspect the `hydrator.prepared_guest` attribute on the activation trace to count hits.

### Upgrade workers with active guests

The `kontinued` and `kontinue-arenafs` DaemonSets use `OnDelete`. A Helm upgrade stages both templates. The pager holds the FUSE connections for all cold-restored guests on its node. A controller restart preserves ongoing page reads. A pager restart during background loading can cost a guest its execution. [Node recovery behavior](../../docs/NODE_RECOVERY.md)

Keep the current runtime installed until its guests have been suspended. Each controller measures the host wrapper version at startup. A memory restore needs matching architecture, CPU profile, runsc version and, on ARM64, an explicit matching pointer authentication state. The CPU profile includes the host page size. Plan capacity on workers with the source fingerprint for snapshots that must retain memory. A snapshot with an unknown version or incomplete fingerprint needs a fresh capture on a verified worker to qualify for memory restore. An opted-in filesystem restore requires a verified layer and matching architecture.

Cordon one worker and allow pending creates, forks, restores and template builds to settle. Suspend its running sandboxes. Resume them on another compatible worker when continued service is needed and confirm guest commands and shared volume access there. Check the source for execution claims, pager registrations and live mounts before replacing its Pods. Resolve any remaining owners before continuing the upgrade.

```sh
set -eu
kubectl cordon "$NODE"
# Complete the guest migrations above before advancing.
worker_pod() {
  kubectl -n kontinue-system get pod -l "app=$1" --field-selector "spec.nodeName=$NODE" -o jsonpath='{.items[0].metadata.name}'
}
kubectl -n kontinue-system exec "$(worker_pod kontinued)" -- sh -ec '
  cd /var/lib/kontinue-arena/cas
  for dir in scratch/ownership page-views; do
    if test -d "$dir"; then
      claim=$(find "$dir" -maxdepth 1 -type f -name "*.json" -print -quit)
      test -z "$claim"
    fi
  done
  awk "/ - fuse[.]arenafs / {exit 1}" /proc/self/mountinfo'
for daemon in kontinue-arenafs kontinued; do
  kubectl -n kontinue-system delete pod "$(worker_pod "$daemon")"
  kubectl -n kontinue-system wait pod -l "app=$daemon" --field-selector "spec.nodeName=$NODE" --for=create --timeout=2m
  kubectl -n kontinue-system wait pod -l "app=$daemon" --field-selector "spec.nodeName=$NODE" --for=condition=Ready --timeout=5m
  kubectl -n kontinue-system get pod "$(worker_pod "$daemon")" -o custom-columns='POD:.metadata.name,IMAGE:.spec.containers[0].image,READY:.status.containerStatuses[0].ready'
done
```

Check that both replacements use the expected digest and that the controller reports the configured volume store. Uncordon the healthy worker, then repeat for the next node. After all replacements, each DaemonSet's `status.updatedNumberScheduled` and `status.numberReady` must equal `status.desiredNumberScheduled`. Allow spare capacity for guests during the upgrade.

### Route application previews

For application previews, set `sandboxDomain` to the gateway’s public DNS name, for example `sandbox.example.com`. Point both the name and its wildcard at the gateway, provision TLS coverage for the names used at each hop, and preserve the original Host header when forwarding requests. A preview address such as `https://8000-build-17.sandbox.example.com` routes to port 8000 of sandbox `build-17` with its access token. With an empty domain, clients route by sandbox ID header or authenticated WebSocket subprotocol.

Use a tenant credential to create, suspend and wake a guest through the deployed Services. The recovery drill checks its PID, memory, file ownership and permissions, and an existing signed link. By default the worker egress policy blocks new outbound connections. Set `worker.egressPolicy` to the site's allowed destinations as needed. [Guest verification](../../docs/DISASTER_RECOVERY.md) · [Carrier egress policy](../../docs/OPERATIONS.md#carrier-egress-on-kubernetes)
