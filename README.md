# Kontinue

English · [简体中文](README.zh.md) · [Architecture](#architecture) · [Try locally](#local-kind-cluster) · [Install on Kubernetes](deploy/production/README.md) · [SDKs](sdk/README.md) · [Benchmarks](#benchmarks) · [Documentation source](https://github.com/lingdie/kontinue-website)

**Kontinue runs stateful sandboxes for AI agents on Kubernetes, without KVM.** Pause a session while an agent waits for input, resume it with the same processes and memory, or fork it to try several approaches in parallel.

Kontinue uses gVisor with `systrap` by default. You can run it on Linux VMs without `/dev/kvm` or nested virtualization if you control the worker runtime.

Each worker keeps a **warm pool of Carrier Pods**. Kubernetes has already scheduled these generic Pods and assigned their IPs. A memory template holds the application state separately. By default, each create request from a template gets a Carrier and runs `runsc restore` to start its own copy of the application.

In a [two-worker Kind test](#benchmarks), 16 concurrent clients used idle Carriers and locally cached templates. From create to the first successful command, **P95 was 163 ms** immediately after the Carrier pool refilled and **200 ms** when clients waited another 690 ms before sending requests. Both measurements include process restore.

## Resume, fork or start from a template

- **Resume one session.** When an agent pauses a sandbox, Kontinue saves its running processes and releases the compute slot. The next request through the Gateway can wake it on a compatible worker with the same server or interpreter state.
- **Fork a live session.** Once an agent has built an index or reached a useful intermediate result, create several children from that point. Each child has its own process memory. If branches mount the same writable volume, they still share writes to that volume.
- **Reuse a starting point.** Start an application once, wait until it is ready and capture a memory template. Each new sandbox starts with the initialized application, including data already loaded into memory.

Use the [Python or TypeScript SDK](sdk/README.md) or the [Go client](pkg/sdk) to run commands and move files. The Gateway also serves application ports and interactive terminals. The [lifecycle example](examples/demo_lifecycle.py) shows how to fork a sandbox and wake a suspended service with an HTTP request.

## Architecture

A client keeps the same sandbox ID across suspend and resume. The worker, Pod and IP can all change. Two services make that possible. The **API Server** decides where each sandbox runs and records its state. The **Gateway** uses the current route to send commands, files and application traffic to the right instance.

[![Kontinue runtime topology showing clients, the control plane, Kubernetes, worker processes, the guest runtime and storage](docs/images/runtime-topology.png)](docs/images/runtime-topology.png)

### From a running application to a template

Consider the [HTTP service in the local example](examples/demo_memory_template.py). At startup it builds a search index in memory and sets a counter to zero. We want each new sandbox to start with that index already built and its own counter.

When you call `POST /v1/templates`, the [template builder](internal/apiserver/template.go) starts a temporary sandbox from a base image and runs your initialization script. The script decides when the application is ready. In the example it waits for a successful HTTP response. Once the script returns, the API Server requests a checkpoint from kubelet. The Kontinue CRI shim forwards the checkpoint request to the worker daemon, `kontinued`, which invokes gVisor.

The checkpoint includes the process tree and its memory. Arena splits memory into 2 MiB chunks, skips zero chunks and identifies the rest by content hash. A manifest describes how to reconstruct the snapshot. Workers can reuse identical chunks and retrieve missing data from shared object storage. Once the template is ready, the builder can go away.

### What determines startup latency

On `POST /v1/sandboxes`, the API Server records the new sandbox in PostgreSQL and [selects a compatible worker](internal/apiserver/placement.go). Startup latency depends on both Carrier availability and snapshot locality.

**Where can the process run?** Kontinue maintains a pool of generic Carrier Pods through the Kubernetes API. Each idle Carrier already has a Pod IP and a network namespace. The API Server reserves one through Redis. On a pool hit, the request skips Pod creation and network setup. If no suitable Carrier is available, the request may wait for a new Pod.

**Where are the snapshot bytes?** The worker uses [Arena](internal/node/arena/manager.go) to prepare the files that gVisor will read.

| Source | What the worker does |
| --- | --- |
| L1 · Local memory | Links the snapshot files already held in tmpfs into a private restore directory. Multiple sandboxes can read the same initial files. |
| L2 · Local disk | Reconstructs the snapshot from chunks in the local content-addressed store (CAS). |
| L3 · Peer or object storage | Fetches missing data from another worker or the object store. With ArenaFS, gVisor can start restoring before all memory pages arrive. Accessing a missing page later can incur network latency. |

The [worker daemon](internal/node/hydrator/service.go) then uses `runsc restore` by default in the Carrier's network namespace. Inside the sandbox, [`ktd`](crates/ktd) runs as PID 1. It applies the new instance identity, credentials and environment before letting the application continue. Two copies can now serve the same index while updating their counters independently.

This explains the [first-command benchmark](#benchmarks). Each request had an idle Carrier and an L1 snapshot. The timer still includes placement, process restore, activation and the first command round trip.

### How traffic reaches the sandbox

After the worker confirms activation, the API Server records `RUNNING` in PostgreSQL and publishes the route in Redis. The [Gateway](internal/gateway/proxy.go) resolves the sandbox ID, checks the access token and forwards traffic to the current Pod IP. Commands, file operations and terminal sessions go to `ktd`. Requests for an application port go to the listening service. The API Server stays out of the normal application data path.

### What survives suspend, resume and fork

- **Suspend.** Kontinue drains the route, captures the current process state and records the snapshot before releasing the worker slot. If the counter was seven, the session checkpoint contains seven. The original template still starts at zero.
- **Resume.** An explicit resume or a request through the Gateway can restore that checkpoint on a compatible worker. The sandbox keeps its ID and gets a new execution ID. Kontinue uses it to reject stale route updates from the previous execution. The next read sees seven.
- **[Fork](internal/apiserver/fork.go).** Kontinue captures a running parent once or reuses a suspended parent's checkpoint. Each child gets its own sandbox ID, credentials and process memory. Both children start at seven and can diverge. A [shared volume](docs/SHARED_VOLUMES.md) remains shared, so branches that need independent file writes should use separate workspaces.

[Architecture guide](docs/ARCHITECTURE.md) · [Template walkthrough](docs/TEMPLATE_TO_SANDBOX.md) · [Ilograph model](ilograph.yaml)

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
| First command, immediately after Carrier pool refill | 16 | 320/320 | 131.12 | 163.17 | 169.48 |
| First command, 690 ms after Carrier pool refill | 16 | 320/320 | 166.67 | 199.69 | 205.56 |
| First HTTP response, OpenSandbox M1 workload on Kontinue | 10 | 600/600 | 131.10 | 168.98 | 205.39 |

On December 5, 2026, two Kind workers shared one Linux arm64 VM with 12 vCPUs and 11.7 GiB of memory. We used [Kontinue 339e1dc](https://github.com/lingdie/kontinue/commit/339e1dc71aa85f4b74a16fc6f1750b49c4513e9b), stock gVisor, Kind networking and local port forwarding. Every request used an idle Carrier Pod.

Before each command burst, each worker had 20 idle Carriers and both template snapshots in its L1 memory cache. All 640 creates ran `runsc restore` after the request arrived. No application instances were restored ahead of time.

The command test ran 20 bursts per condition. The HTTP row pools three rounds of 200 requests. Timings exclude warmup and waits between bursts. These runs measure warm startup on one host. Carrier pool exhaustion, remote snapshot reads and sustained load need separate measurements.

[Per-request timings and calculation](benchmark/README.md#december-2026-startup-latency) · [Repeat the command test](benchmark/handoff/README.md#repeat-the-stock-runtime-comparison) · [Repeat the HTTP test](benchmark/README.md#opensandbox-m1-workload)

## Deploy on your cluster

You need administrative access to Linux workers to configure containerd, the Kontinue CRI shim, kubelet checkpointing and privileged node services. The [Helm installation guide](deploy/production/README.md) covers PostgreSQL, Redis, S3-compatible snapshot storage and the shared filesystem.

For cross-worker resume, match the CPU architecture, CPU profile and `runsc` version. In a [two-worker NFS upgrade test](docs/SHARED_VOLUMES.md#mount-loss-and-worker-upgrade-verification), the restored process kept its PID and memory and could read the same workspace. Back up shared volumes separately from memory checkpoints.

- [Operations](docs/OPERATIONS.md) covers worker maintenance, network policy, credentials and snapshot storage.
- [Node recovery](docs/NODE_RECOVERY.md) and [disaster recovery](docs/DISASTER_RECOVERY.md) describe failure cases and recovery drills.
- [Development guide](docs/DEVELOPMENT_STANDARDS.md) covers builds and tests. Start with `make build` and `make test`.
