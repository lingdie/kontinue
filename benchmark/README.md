# Kontinue benchmark

The [code repair comparison](branches/README.md) measures time to deliver a complete group of patches and test results. It compares fresh processes, memory templates, JSON context reuse and live forks at widths 1, 4 and 16.

The [Carrier refill study](refill/README.md) compares cold starts with and without concurrent background starts, including the per-node limit sweep and recovery checks.

The [development refactor comparison](review-20261205/README.md) measures first-command latency against `86c8b07` under consecutive bursts and with a full Carrier pool. It includes per-request timings and pool hit counts.

The [December 2026 stock runtime baseline](handoff/kind-20261205.zh.md) includes 320 requests sent immediately after Carrier pool refill on a fresh two-worker Kind cluster. Each used an idle Carrier Pod and restored a locally cached snapshot after the request arrived. First-command P95 was 163.17 ms.

Measure what a tenant waits for when creating, suspending, forking or waking a sandbox. The runner uses the repository's Python SDK against the lifecycle API and Gateway. It records each observation, including failures, and checks that the API returns HTTP 404 for every sandbox reserved by the run.

Keep new results locally or download the artifacts from [GitHub Actions](https://github.com/lingdie/kontinue/actions/workflows/benchmark.yml). Git ignores `benchmark/reports/`.

For a breakdown of placement, Carrier reservation, worker dispatch and native restore queueing under concurrency, see the [handoff experiment](handoff/README.md).

The [experimental Sentry build](gvisor/README.md) includes the optional schema and object graph patches with their CPU and latency results. It does not change the deployed runtime.

## December 2026 startup latency

The [timing samples](kind-20261205-ms.json) contain 1,240 client latencies in milliseconds, including the [README measurements](../README.md#benchmarks) and a historical control. All measured requests succeeded. Both tests used services built from `339e1dc` and stock runsc `release-20261116.0` on two Kind workers sharing one arm64 VM. Each worker had 20 generic Carriers when fully replenished.

- `now` contains the first-command samples shown in the README. Each of the 20 bursts started as soon as both Carrier pools were full and both templates were in L1. The [current runner](handoff/README.md#repeat-the-command-test) uses this condition. The archived `idle` series contains a separate control recorded after a period of inactivity. Each array holds 16 requests. Both series exclude warmup.
- `http` contains `first_ping_ms` from the [M1 profile](#opensandbox-m1-workload), grouped by round. Each inner array holds 200 attempts in waves of ten, excluding two warmups. All 600 allocations used the Carrier Pod pool. The timer includes the Gateway round trip to the guest HTTP listener.

Run this from the repository root to recompute nearest-rank percentiles across requests in each condition. Pool the observations before taking percentiles so each request has equal weight.

```sh
python3 - <<'PYTHON'
import json
from math import ceil
from pathlib import Path

samples = json.loads(Path("benchmark/kind-20261205-ms.json").read_text())
print("case  count  P50  P95  P99 (ms)")
for name, groups in samples.items():
    values = sorted(t for group in groups for t in group)
    n = len(values)
    print(name, n, *(f"{values[ceil(n * p / 100) - 1]:.2f}" for p in (50, 95, 99)))
PYTHON
```

## Reproduce a run

Use Python 3.10+ and a running Kontinue deployment. For the local two-worker cluster, run `make kind-up` and export `KONTINUE_TENANT_TOKEN` using the command in the [Kind setup](../README.md#local-kind-cluster). The defaults are `http://127.0.0.1:18081` for the API and `http://127.0.0.1:18080` for the Gateway. Set `KONTINUE_API_URL` and `KONTINUE_GATEWAY_URL` for another installation.

```sh
python3 benchmark/bench.py run --profile smoke --context kind-kontinue-dev
python3 benchmark/bench.py run --profile reference --context kind-kontinue-dev --output tmp/baseline
python3 benchmark/bench.py run --profile reference --context kind-kontinue-dev --output tmp/candidate
python3 benchmark/bench.py compare tmp/baseline tmp/candidate --fail-percent 20
```

Each run creates a fresh output directory. Omit `--context` to run with tenant API access alone. When supplied, the named context must describe the target deployment. The runner reads worker capacities, system image IDs and configured pool sizes. Use repeated `--suite` flags to select workloads. By default the runner bakes a temporary L1-pinned Python agent template. Use `--template-id ID` to borrow an existing ready template with a shell and the standard utilities used below.

## Retention soak

Use a dedicated two-worker Kind cluster with [Arena budgets](../docs/OPERATIONS.md#pause-new-placement-at-an-arena-watermark) enabled, no other sandbox workloads and matching API, Gateway and tenant settings. Set `CLUSTER_NAME` to the Kind cluster name. Install the matching Linux `ktctl` in each worker container. Run on a host that can stay awake for the whole window.

```sh
mkdir -p benchmark/reports
python3 benchmark/retention_soak.py --context "kind-${CLUSTER_NAME}" \
  --output "benchmark/reports/retention-$(date +%s).jsonl" \
  --seconds 86400 --interval 120 --concurrency 2 --hold 45 --drain 480
```

Each round restores two sandboxes from an unpinned template, starts a process with a random marker, suspends for 45 seconds and checks the original process and execution generation after resume. The runner deletes both sandboxes, verifies their absence and samples each worker with `ktctl arena-usage`. The JSONL file records timings, errors, gaps and post-run drain samples. A gap over the interval plus 15 seconds, or a wall-clock divergence over 15 seconds, restarts the continuous clock. Earlier failures and gaps remain in the report and cause a nonzero exit. After deleting the template and its snapshot the runner waits for no active claims or skipped mounts, empty local snapshot directories and zero release records. Captured chunks and downloaded pages have separate pressure-based policies.

### Retirement with a resident sandbox

Use the same dedicated setup. Wait until previous snapshots are gone. Keep one sandbox running and cycle eight others through suspend, resume, process verification and deletion.

```sh
mkdir -p benchmark/reports
python3 benchmark/retention_busy.py --context "kind-${CLUSTER_NAME}" \
  --output "benchmark/reports/busy-$(date +%s).jsonl" \
  --rounds 4 --concurrency 2 --drain 185
```

The resident's worker must host at least one successful job. The drill checks its original execution, PID marker and live template throughout the drain. It requires both a visible backlog of retired directories and release records and a final count of zero before releasing the resident. The first sample reports pre-existing release records, which can include the template builder and earlier runs. The drain limit is a test timeout. The two-minute release grace and the worker scan schedule still apply.

## Workloads and units

| Suite | What one successful trial measures |
|---|---|
| `schedule-burst` | One clone from the default template tier. Measure from just before create until its API response (`api_ack_ms`) and until the Gateway completes the first verified `echo ready` (`first_exec_ms`). Each wave releases its sandboxes before the next wave. Each sample records the actual warm or cold allocation. |
| `cold-start` | The same two timers, with a fresh Carrier tier per sandbox. Each trial must report `COLD_FALLBACK`. The template and image may already be cached. |
| `steady-churn` | One create, verified guest command and delete. The load generator schedules arrivals at a fixed rate with a bounded worker pool. Cycle latency starts when a worker takes the request. Throughput includes the offered interval and any time required to drain the queue. |
| `pause-resume` | One explicit suspend and resume, timed separately. An additional timer runs from the resume request through reading a random marker from the restored process at its original PID. |
| `stateful-fork` | One fork of a live parent into two named children. Measure the fork API call, then the time from that call through verifying the parent's in-memory marker in both children. |
| `wake-storm` | One concurrent Gateway command against an explicitly suspended guest. Every caller must recover the marker. After each group, check that the execution ID advanced exactly once. |

The smoke and reference [profiles](profiles.json) fix the warm-up count, concurrency, sample counts, churn rate, fork width and wake fan-out. The smoke and reference profiles run the suites in the order above. The reference profile takes 32 startup samples per concurrency level (1, 4, 8 and 16), 8 forced-cold samples, 60 churn cycles at 4/s, and 8 rounds per stateful workload. The runner allows the warm pool to replenish naturally across waves. SDK retries are disabled for timed requests.

`report.json` stores successful and failed trials, nearest-rank P50/P95/P99, throughput, cleanup and environment. `summary.md` renders the same results. Successful trials/s uses the summed measurement windows. Burst windows exclude cleanup, pause and fork windows include parent setup, and wake windows cover only the concurrent Gateway calls. Use the individual latency timers for the operation named in each row. A partial trial contributes to the failure count and is excluded from percentiles.

### OpenSandbox M1 workload

```sh
python3 benchmark/bench.py run --profile opensandbox-m1 --context kind-kontinue-dev --output tmp/m1
```

This profile bakes a guest HTTP listener into a temporary template. The client starts its clock before create and stops after receiving HTTP 200 and the body `pong` from the clone on port 8000 through the authenticated Gateway. If you pass `--template-id`, the borrowed template must already serve that response at `/ping`. A separate timer records the create API acknowledgement.

Each of three rounds warms up twice and measures 200 attempts in waves of 10. Each caller deletes its sandbox after its timing ends. Waves wait for deletion and then pause five seconds before the next wave. A transient readiness failure triggers another probe after 10 ms. Sample percentiles exclude failures. The report preserves the attempts and allocation modes for calculating pooled and per-round percentiles.

## GitHub Actions and comparisons

The workflow builds this checkout and deploys a new two-worker Kind cluster on an Ubuntu 24.04 x86-64 runner. Pushes that change the benchmark harness, the Kind database images or the shared build and deployment scripts run the benchmark. Manual dispatch supports profile selection once the workflow is on the default branch. The job summary shows the measured tables and its downloadable artifact contains both report files. The two Kind workers share one Docker host in each environment. Worker capacity values describe what Kubernetes sees, and the client checkout SHA identifies the load generator. Use the image IDs in the report to identify the deployment.

The offline comparison requires passing reports with the same workload configuration, template settings and measured cases. It prints the percent change for each P95. An optional threshold exits with code 3 if exceeded. For release comparisons run both revisions on the same runner class with the same runtime, node topology and pool settings. The small smoke profile is intended to exercise the paths.

For deeper investigation of an individual Kind cluster, the existing `hack/benchmark_overflow.py` includes pool, span and Carrier diagnostics. The public-API workloads and archived bundle layout take inspiration from the [OpenSandbox benchmark](https://github.com/opensandbox-group/OpenSandbox/tree/main/benchmark).
