# Kontinue

English · [简体中文](README.zh.md) · [Try locally](#local-kind-cluster) · [Install on Kubernetes](deploy/production/README.md) · [SDKs](sdk/README.md) · [Benchmarks](#benchmarks) · [Documentation source](https://github.com/lingdie/kontinue-website)

**Kontinue runs stateful sandboxes for AI agents on Kubernetes, without KVM.** Pause a session while an agent waits for input, resume it with the same processes and memory, or fork it to try several approaches in parallel.

Kontinue uses gVisor with `systrap` by default. You can run it on Linux VMs without `/dev/kvm` or nested virtualization if you control the worker runtime.

In a [two-worker Kind test](#benchmarks) with warm Pods and cached templates, 16 concurrent clients went from create to the first successful command in **163 ms at P95** immediately after the pool refilled and **200 ms at P95** after a short idle interval.

## Resume, fork or start from a template

- **Resume one session.** When an agent pauses a sandbox, Kontinue saves its running processes and releases the compute slot. The next request through the Gateway can wake it on a compatible worker with the same server or interpreter state.
- **Fork a live session.** Once an agent has built an index or reached a useful intermediate result, create several children from that point. Each child has its own process memory. If branches mount the same writable volume, they still share writes to that volume.
- **Reuse a starting point.** Start an application once, wait until it is ready and capture a memory template. Each new sandbox starts with the initialized application, including data already loaded into memory.

Use the [Python or TypeScript SDK](sdk/README.md) or the [Go client](pkg/sdk) to run commands and move files. The Gateway also serves application ports and interactive terminals. The [lifecycle example](examples/demo_lifecycle.py) shows how to fork a sandbox and wake a suspended service with an HTTP request.

## Local Kind cluster

The [memory template example](examples/demo_memory_template.py) starts a small HTTP service. At startup it builds an index, generates a random marker and sets a counter to zero. The example captures the running service and creates two sandboxes from it.

Run from the repository root with Docker, Kind, kubectl, Helm or the Cilium CLI, Make, Go, Rust and Python 3. The Docker host must provide `/dev/fuse`. Use a disposable cluster. The [setup script](hack/deploy-kind.sh) switches your kubectl context and can recreate an existing `kontinue-dev` cluster when installing Cilium.

```bash
make kind-up

export KONTINUE_API_URL=http://127.0.0.1:18081
export KONTINUE_GATEWAY_URL=http://127.0.0.1:18080
export KONTINUE_TENANT_TOKEN="$(
  kubectl --context kind-kontinue-dev -n kontinue-system \
    get secret kontinue-api-credentials -o json |
  python3 -c 'import base64, json, sys
data = json.load(sys.stdin)["data"]
token = json.loads(base64.b64decode(data["tenants.json"]))["local"]
print(token[0] if isinstance(token, list) else token)'
)"
python3 examples/demo_memory_template.py
```

Here is the output from one run. Your marker will differ.

```text
Clone  Request      Bake marker       Hits  Index lookup
A      GET  /state  ab205db07958a538     0  42
B      GET  /state  ab205db07958a538     0  42
A      POST /inc    ab205db07958a538     1  42
B      GET  /state  ab205db07958a538     0  42
```

Both copies inherited the same marker and index. Incrementing A left B at zero. The script checks these values, verifies distinct sandbox IDs and access tokens, and deletes its sandboxes and template. Run `make kind-down` when you want to delete the development cluster.

## Benchmarks

Both tests start the clock **before the SDK sends the create request**. The command test ends when the Gateway returns the expected output of `echo ready`. The HTTP test ends when a service captured in the template returns HTTP 200 with `pong` through the Gateway.

| Client waits for | Concurrency | Succeeded | P50 (ms) | P95 (ms) | P99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| First command, immediately after pool refill | 16 | 320/320 | 131.12 | 163.17 | 169.48 |
| First command, 690 ms after refill | 16 | 320/320 | 166.67 | 199.69 | 205.56 |
| First HTTP response, OpenSandbox M1 workload on Kontinue | 10 | 600/600 | 131.10 | 168.98 | 205.39 |

On December 5, 2026, two Kind workers shared one Linux arm64 VM with 12 vCPUs and 11.7 GiB of memory. We used [Kontinue 339e1dc](https://github.com/lingdie/kontinue/commit/339e1dc71aa85f4b74a16fc6f1750b49c4513e9b), stock gVisor, Kind networking and local port forwarding. Every request used a warm Carrier Pod. Each command request restored a locally cached template.

The command test ran 20 bursts per condition. The HTTP row pools three rounds of 200 requests. Timings exclude warmup and waits between bursts. These runs measure warm startup on one host. Pool exhaustion, remote snapshot reads and sustained load need separate measurements.

[Per-request timings and calculation](benchmark/README.md#december-2026-startup-latency) · [Repeat the command test](benchmark/handoff/README.md#repeat-the-stock-runtime-comparison) · [Repeat the HTTP test](benchmark/README.md#opensandbox-m1-workload)

## How startup works

1. **Capture the process.** The [template builder](internal/apiserver/template.go) runs the initialization script and requests a kubelet checkpoint. The Kontinue CRI shim forwards it to the worker, where gVisor saves the running application.
2. **Reuse the Pod setup.** A Carrier is a generic Pod with networking already configured. [Placement](internal/apiserver/placement.go) prefers a compatible worker with a local snapshot. If the pool is empty, Kubernetes may need to start another Pod.
3. **Restore a separate sandbox.** The worker restores the snapshot into the Carrier using gVisor. The guest agent sets up the new identity and credentials before resuming the workload. The Gateway can route requests once activation succeeds.

[Template walkthrough](docs/TEMPLATE_TO_SANDBOX.md) · [Architecture](docs/ARCHITECTURE.md) · [Ilograph model](ilograph.yaml)

## Deploy on your cluster

You need administrative access to Linux workers to configure containerd, the Kontinue CRI shim, kubelet checkpointing and privileged node services. The [Helm installation guide](deploy/production/README.md) covers PostgreSQL, Redis, S3-compatible snapshot storage and the shared filesystem.

For cross-worker resume, match the CPU architecture, CPU profile and `runsc` version. In a [two-worker NFS upgrade test](docs/SHARED_VOLUMES.md#mount-loss-and-worker-upgrade-verification), the restored process kept its PID and memory and could read the same workspace. Back up shared volumes separately from memory checkpoints.

- [Operations](docs/OPERATIONS.md) covers worker maintenance, network policy, credentials and snapshot storage.
- [Node recovery](docs/NODE_RECOVERY.md) and [disaster recovery](docs/DISASTER_RECOVERY.md) describe failure cases and recovery drills.
- [Development guide](docs/DEVELOPMENT_STANDARDS.md) covers builds and tests. Start with `make build` and `make test`.
