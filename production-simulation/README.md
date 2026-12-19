# `pggql-tools` Production-Scale Simulation (`tiny` / `P0` / `P1` / `P2` / `P3`)

This directory contains the Azure Infrastructure-as-Code (Bicep) templates and wave orchestration scripts for qualifying `pggql-tools` across all combinations of **5 scales (`tiny`, `P0`, `P1`, `P2`, `P3`) × 7 sources (`csv`, `postgres`, `age`, `neo4j44`, `neo4j526`, `cosmos`, `gremlin`) × 2 targets (`pg18`, `pg19`)**.

---

## Directory Layout

```text
production-simulation/
├── README.md
├── infra/
│   ├── main.bicep                       # Pod-scoped VNet, NSG, 3 VMs, and optional Cosmos DB
│   ├── pod-vm.bicep                     # Ubuntu 24.04 LTS VM + Accelerated Networking + Premium SSD v2
│   ├── cosmos-source.bicep              # Cosmos DB NoSQL (supplychain: vertices, edges, gremlin_graph)
│   └── parameters/
│       ├── pod-a-japaneast.json         # Pod A (rg-pggql-sim-pod-a-jpe, japaneast: csv, neo4j44, neo4j526)
│       ├── pod-b-eastus2.json           # Pod B (rg-pggql-sim-pod-b-eus2, eastus2: postgres, age)
│       └── pod-c-westus2.json           # Pod C (rg-pggql-sim-pod-c-wus2, westus2: cosmos, gremlin)
└── scripts/
    ├── activity.py                      # Loader CPU, pressure, WAL, checkpoints and VACUUM progress
    ├── common.sh                        # Shared logging, SHA-256, receipt writer, container runtime detection
    ├── run-wave0-local.sh               # Local Wave 0 E2E smoke + fault-resume validation (tiny fixture)
    ├── deploy-azure-pod.sh              # Provisions a Pod in Azure and writes <pod>-deployment.json
    ├── bootstrap-vm.sh                  # Formats/mounts /data (XFS, noatime) and starts source/target containers
    ├── run-pod-matrix.sh                # Runs PG18 then PG19 per source and scale
    ├── inject-fault.sh                  # Deterministic fault injection (F1 SIGKILL, F2 source, F3 target, F4 reboot)
    ├── collect-evidence.sh              # Aggregates JSON receipts into SUMMARY.md and verifies RootSHA256 parity
    └── teardown-azure.sh                # Deletes all simulation resource groups, verifies 404/empty, writes receipt
```

---

## Regional pods and P2/P3 sizing

|Pod|Azure region|Sources on the shared loader|Dedicated targets|Cases per wave|
|---|---|---|---|---:|
|A|Japan East|CSV, Neo4j 4.4 and 5.26|PG18, PG19|12|
|B|East US 2|PostgreSQL and AGE|PG18, PG19|8|
|C|West US 2|NoSQL and Gremlin backing documents in Cosmos DB|PG18, PG19|8|

The [P2/P3 plan](results/azure-p2-p3-plan-202701/README.ja.md) includes [adjustable estimates](results/azure-p2-p3-plan-202701/estimate.html), [P1 inputs](results/azure-p2-p3-plan-202701/P1.csv), [pricing](results/azure-p2-p3-plan-202701/retail.csv) and [quota observations](results/azure-p2-p3-plan-202701/capacity.csv) from 18 December 2026. All nine VMs default to `Standard_E16bs_v5` for these waves. Each region uses 48 vCPUs. Pod C provisions two containers with a maximum of 100,000 RU/s each. Recheck pricing, subscription limits and capacity before each deployment.

|Wave|Premium SSD v2 per VM on LUN 0|IOPS|MB/s|Hours per trial|USD per trial|
|---|---:|---:|---:|---:|---:|
|3 (P2)|2 TiB|20,000|750|9.58|312.45|
|4 (P3)|4 TiB|40,000|1,000|87.14|2,944.94|

The baseline assumes sequential trials and concurrent pods. It bills all three pods through the end of the slowest pod, including a Bastion allowance. Two trials per wave total about 193.43 hours and USD 6,514.78. The [scenario range](results/azure-p2-p3-plan-202701/estimates.csv) is USD 4,346–12,832. Measure actual disk growth, RU usage, throttling and stage times in P2 before authorizing P3. Budget separately for reruns, rehearsals and monitoring.

The deployment propagates these tags to taggable resources, including the run ID.
- `runId`
- `project: 'pggql-tools'`
- `purpose: 'production-simulation'`
- `pod: podName`
- `wave: wave`
- `autoDelete: 'true'`

---

## Execution Workflow

### 1. Wave 0: Local Qualification (`tiny` — 160 Vertices, 400 Edges)

```bash
./production-simulation/scripts/run-wave0-local.sh
```

Requires Python 3.10+, psql, Go, PostgreSQL 18 and 19 with pg_gql 1.0.0, AGE and Neo4j 5.26. Wave 0 checks all eight local combinations and one PostgreSQL → PG18 SIGKILL recovery. Missing prerequisites fail the wave. Use disposable source databases because seeding replaces test data.

### 2. Evidence v4

Set a fresh `PRODSIM_RUN_ID` per trial and keep it across all pods in the campaign. The local launcher generates one if omitted. Reports go to `results/runs/<run>/<wave>/<route>/` with a sibling `<route>-receipt.json`. The launcher refuses to reuse a route directory. It preserves the loaded graph. Provision storage for independent clean and recovery graphs. Keep these files private since plans contain connection environment names and source paths.

Each receipt hashes the raw artifacts. Its own SHA-256 uses Python JSON with sorted keys and compact separators, excluding the checksum field. This detects accidental edits. It cannot authenticate an author. The collector independently checks job and graph identity, plan hashes, deadlines, counts, current verification, publication, actual range roots and fault observations. Missing reports, duplicate attempts and partial matrices fail. The local Wave 0 is separate from 42, 28, 28 and 28 planned Azure routes.

```sh
export PRODSIM_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
./production-simulation/scripts/run-wave0-local.sh
./production-simulation/scripts/collect-evidence.sh --wave wave0
```

<a id="2-evidence-v3"></a>

#### Load and verification timings

Completed CLI reports include `phaseNs`, a map of elapsed nanoseconds measured on a monotonic clock. Each parallel pass ends when its workers finish. Divide the sum by 1,000,000 and truncate once to recover `durationMs`. The runner's `stageMs` also includes process startup and work outside the timed CLI function. Keep those two measurements separate.

|Command|Ordered phases|Scope|
|---|---|---|
|Load or resume|`prepare`, `nodes`, `finalizeNodes`, `edges`|Prepare the job, stream nodes, finalize nodes and stream edges. Streaming includes source reads and target writes.|
|Graph finalization within load or resume|`finalizeInit`, `vacuum.nodes`, `vacuum.edges`, `adjacencyBounds`, `adjacencyOut`, `adjacencyIn`, `adjacencyStats`, `analyzeEdgeMap`, `finalizeState`|These phases sum to `finalizeMs` after truncation. The load total already includes them.|
|Verify|`graphCheck`, `adjacencyCheck`, `sourceSnapshot`, `targetCounts`, `targetNodes`, `targetEdges`, `samplesAndDigests`, `gql`|The comparison includes source reads, target scans, sample and digest checks and GQL queries. The independent range digest after publication has its own stage.|

A resume omits completed phases. A replay that writes no rows reports only `prepare`. A killed process has an outer stage duration and no completed phase report. The collector checks phase membership, sums and finalization time. It reports the sample count, median, minimum and maximum per phase in `distributions[].phaseMs`, excluding skipped phases. Each trial retains individual `stageMs`, `phaseMs` and `postgres` measurements.

#### Target PostgreSQL statistics

The benchmark configures `wal_compression=zstd` explicitly for both PostgreSQL releases on Azure and locally. The target must support zstd. The runner checks the effective value at preflight and in each snapshot. The v4 collector also checks both snapshots and rejects other codecs.

The runner saves `<stage>-pg-before.json` and `<stage>-pg-after.json` for load, replay, resume, verify and each fault attempt. It runs a single read-only query on each side of the timed interval. The F4 pair spans the loader reboot. Each snapshot records the run, job, plan, target, stage, sampling time, database OID, postmaster start time and selected settings. The receipt covers both files. The probes never run `ANALYZE` or reset counters.

- [The snapshot query](scripts/target_stats.py) reads `pg_stat_database`, `pg_stat_wal`, `pg_stat_checkpointer` and `pg_stat_io`. Database counters include other sessions. WAL, checkpoint and I/O counters cover the whole instance. Activity from concurrent routes and the probes themselves can contribute. Reporting can lag. I/O times in milliseconds overlap across workers.
- For `id_map`, `edge_map` and the private graph's `nodes` and `edges`, keep scan counts, row estimates, changes since analysis, manual and automatic maintenance counts, last vacuum and analysis timestamps, the sampled ID histogram upper bound and job membership in the most common values where available. The mapping tables span jobs. An absent table before the first load or a missing sample does not imply zero rows.
- The summary includes per-stage counter differences and the table statistics after the command. A restart, reset or falling counter makes the affected difference `null`. Disabled I/O timing makes the corresponding time differences `null`. The supplied test containers enable `track_io_timing` and `track_wal_io_timing`. Account for their overhead when comparing runs.

#### Source CPU and target activity

Each stage with PostgreSQL snapshots also has a hashed `<stage>-activity.jsonl` file. The [sampler](scripts/activity.py) prepares one read-only probe session before timing, then submits at most one query at a time, approximately every 250 ms. It records the response timestamp on the loader clock (`sampleNs`), monotonic request and observation times (`requestTickNs`, `tickNs`), and CPU counters. Stage boundaries have their own CPU samples. For F1–F4 the stream ends just before injection so a stopped target or reboot cannot invalidate the probe. The outer stage and PostgreSQL snapshots still cover recovery.

- **Source VM.** Linux `/proc/stat` ticks cover the whole loader VM, including other lanes and any co-located source. Busy time excludes idle, I/O wait and steal time. Guest ticks are already included. `logicalCPUs` counts CPUs visible to the loader and can exceed a container's CPU quota. `pressurePct` divides the change in `some total` from `/proc/pressure/cpu` by monotonic elapsed time in microseconds. It measures the share of time at least one runnable task waited for CPU. When a fully saturated interval exceeds 100% by at most the measured final counter read latency, the reported value is capped at 100%. Larger overruns yield `null`. I/O wait is reported separately as `ioWaitPct`. Keep simultaneous VM measurements separate.
- **Target instance.** Each sample includes WAL insert position in bytes, WAL bytes and full-page images, timed, requested and completed checkpoint counts, buffers written and the checkpointer wait event. The WAL position can advance ahead of statistics updates. Use stage deltas for totals and raw samples to locate activity. A wait event alone cannot establish a checkpoint start time.
- **Target database.** Samples include the number of client VACUUM commands waiting on locks and progress on the two mapping tables and the job's node and edge tables. Each entry includes manual or automatic execution, phase, block counts and wait event. The sampler retains no SQL text, connection strings or keys. Compare observations with the CLI phases and the cumulative counts and timestamps in the table snapshots.
- **Coverage.** Each trial's `activity[stage]` includes `sourceCPU`, sample count, maximum spacing and the number of samples that contained each kind of VACUUM activity. Counts refer to observations. Short operations can finish between probes. A zero here cannot rule out a vacuum. The JSON summary uses `null` for unavailable CPU measurements, such as a non-Linux loader, missing PSI or a counter reset. The Markdown report shows a dash. The extra queries and reads have a cost, so compare runs using the same format.

#### Target scheduling

For performance measurements, run **one target at a time per pod**. Both targets share the loader and its CPU and disk counters. Independent pods can still run concurrently. Within a pod, seed each source once. Complete the clean PG18 route through the post-publication range digest, then run PG19. For P0 through P3, run the two recovery routes in the same order before moving to the next source. This is the default in both `orchestrate-pod.sh` and `run-pod-matrix.sh`. It leaves the worker count within a migration unchanged.

For a separate contention experiment, pass `--parallel-targets` to either script. This allows concurrent clean routes and P0/P1 F1 pairs. P2/P3 recovery remains sequential because a fault can disrupt the shared source or loader. Use a separate run ID for diagnostics.

New receipts record `targetExecution` as `solo` or `parallel`. The collector checks the complete route intervals in each pod, including recovery and verification, and lists `overlappingRoutes` in the JSON. It infers the schedule of older receipts from their timestamps. A declared parallel pair or an observed overlap makes a route ineligible for `--performance`. The collector also refuses to pool solo and parallel measurements of the same route. This check covers routes in the submitted wave. Keep unrelated jobs off the loader.

To compare two complete solo trials, set `RUN_A` and `RUN_B` to their IDs and choose new output paths.

```sh
./production-simulation/scripts/collect-evidence.sh --wave wave2 \
  --run-id "$RUN_A" --compare-run "$RUN_B" --performance \
  --output-json comparison.json --output-md comparison.md
```

The collector reads archived v2 and v3 campaigns and leaves missing measurements empty. Keep receipt formats separate. Use `--performance` for repeated v4 trials under matching build, hardware, worker, batch and PostgreSQL settings with statistics and I/O timing enabled. Observed windows of at least 250 ms require CPU and pressure measurements for performance qualification. Counter resets during completed commands invalidate this comparison. The Azure resource and memory requirements below also apply.

The [local P1 investigation](results/load-timing-20261218/README.ja.md) includes [28 loads](results/load-timing-20261218/trials.csv), [paired estimates](results/load-timing-20261218/summary.csv) and [verification timings](results/load-timing-20261218/verify.csv). Refreshing `edge_map` statistics cost 0.219 s on PG18 and 0.167 s on PG19 on average. The mean changes in total load time were +0.444 s and −0.038 s. Both 95% confidence intervals included zero. The local results do not establish the cause of the earlier Azure timing differences.

The simulator uses seed 20260829. The shard counts are 4, 4, 4, 4 and 8. The corresponding leaf counts are 18, 18, 64, 561 and 5600. Each label or edge type starts a new sequence of 100,000-row leaves. The range root hashes the ordered leaf metadata and digests. It differs from the CSV fixture hash. Gremlin includes partition and document IDs. Recompute [reference values](scripts/roots.json) with `go run ./production-simulation/reference tiny 4` and `GREMLIN=1 go run ./production-simulation/reference tiny 4`. The reference implementation shares fixture generation with the simulator.

#### Azure P1 results for all 28 cases

On 18 December 2026, the [full Wave 2 revalidation](results/azure-p1-solo-20261218/README.ja.md) ran 14 clean migrations and 14 F1 recoveries on each of three independent Azure deployments of `d57ce09`. Each used seven sources, PG18.7 and PG19.0, four workers, 10,000-row batches and `wal_compression=zstd`. All [84 trials](results/azure-p1-solo-20261218/current-trials.csv) passed verification and the post-publication digest across 64 ranges covering 1.6 million nodes and 4 million edges. Peak RSS stayed below 2 GiB.

Both solo runs passed `collect-evidence.sh --performance` across all 28 cases. A separate run with `--parallel-targets` measured contention. The collector rejected mixed schedules. The table compares that single concurrent observation per case with the mean of the two solo observations. CPU pressure is the percentage of time at least one task waited for CPU on the shared loader VM (Linux CPU PSI `some`).

| Command | Cases | Concurrent (s) | Solo (s) | Time saved | CPU pressure, concurrent → solo |
|---|---:|---:|---:|---:|---:|
| Clean load | 14 | 118.5 | 99.8 | 15.8% | 29.3% → 2.6% |
| F1 resume | 14 | 92.3 | 84.0 | 9.0% | 21.6% → 1.7% |
| Verify after load or resume | 28 | 116.1 | 80.5 | 30.7% | 38.8% → 6.0% |

Clean loads averaged 14.5% less time on PG18 and 17.1% less on PG19. Including the interrupted attempt, F1 writes fell from 121.1 s to 102.4 s on average. Resume alone took slightly longer on average for CSV and PostgreSQL sources targeting PG18. Both solo trials verified faster in every case. The [source snapshot phase](results/azure-p1-solo-20261218/phase-comparison.csv) accounted for about 95% of verification time saved. Verification excludes the post-publication digest.

Use solo trials for per-route comparisons. Budget separately for [elapsed time to finish both targets](results/azure-p1-solo-20261218/pairs.csv), which rose from 294.2 s to 442.1 s on average (+50.3%). The small sample and separate VMs limit conclusions about causality.

The [earlier full P1 run](results/azure-20261217/README.ja.md) used `753213f` and v2 receipts without CPU pressure. Against that baseline, the new solo means were 24.3% lower for clean loads, 18.2% lower for resume and 46.0% lower for verification. These differences also include code and configuration changes. The [aggregates](results/azure-p1-solo-20261218/aggregates.csv) identify this baseline as `historical` and the same-build control as `parallel`. Repeating P1 leaves coverage at 70 of 126 Azure cases. P2 and P3 remain pending.

#### Azure P1 follow-up on 18 December 2026

The [targeted revalidation](results/azure-p1-20261218/README.ja.md) used v3 evidence for the eight P1 routes where verification slowed down after bounding prefetch. Both trials on each route passed all three verification tiers and the independent range digest. Peak RSS reached 856.1 MiB. This earlier experiment covered a subset of Wave 2.

| Source and scenario | PG18 verify (s) | PG19 verify (s) | PG18 load or resume change (s) | PG19 load or resume change (s) |
|---|---:|---:|---:|---:|
| PostgreSQL clean | 494.13 → 76.07 | 453.10 → 73.86 | −0.95 | −1.42 |
| Neo4j 4.4 F1 | 525.65 → 120.82 | 480.95 → 116.89 | +7.64 | +6.26 |
| Neo4j 5.26 clean | 541.68 → 131.07 | 495.59 → 125.94 | +16.20 | +12.75 |
| Neo4j 5.26 F1 | 537.30 → 132.21 | 498.35 → 127.03 | +5.41 | +4.96 |

Arrows compare the [previous single observation](results/azure-20261217/memory-recheck.csv) with the new two-run mean. Changes subtract the previous observation from that mean. F1 timings exclude the interrupted attempt. The [individual trials](results/azure-p1-20261218/trials.csv) and [PostgreSQL counters](results/azure-p1-20261218/postgres.csv) separate the cost of updating statistics from the total load time.

In a [separate experiment](results/azure-p1-20261218/diagnostic.csv), both targets rescanned 155 of 256 ranges when the planner only had statistics for the preceding job. After `ANALYZE pgt_meta.edge_map`, neither target rescanned a range. The earlier campaign did not capture plans, so the precise contribution to its delays remains unknown.

#### Neo4j 5.26 load investigation

The [30 additional P1 loads](results/azure-neo4j526-load-20261218/README.ja.md) isolated the CLI, I/O timing, shared CPU and checkpoint effects. The same-VM mean differences between the new and old CLI were +0.18 s on PG18 and +0.38 s on PG19. Running each lane alone shortened its load by about 26 s. Both earlier campaigns ran the lanes concurrently and lack CPU pressure data, so the historical increase cannot be fully attributed.

In the checkpoint experiment the previous `wal_compression=on` setting resolved to `pglz` on PG18 and `zstd` on PG19. Switching the codecs reversed the edge VACUUM times. PG18 fell from 9.20 to 3.56 s and PG19 rose from 3.48 to 9.04 s. These were diagnostic loads before standardizing on zstd. They do not count as additional qualification routes.

#### Azure P1 results with zstd on both targets

[All 12 clean Neo4j 5.26 migrations](results/azure-neo4j526-zstd-20261218/README.ja.md) passed verification and the post-publication range digest. Each cell below is a mean across three trials. CPU pressure is the share of time before graph finalization when at least one task on the shared VM waited for CPU.

|Target|Solo load|Concurrent load|Extra time per load|Solo CPU pressure|Concurrent CPU pressure|
|---|---:|---:|---:|---:|---:|
|PG18|95.67 s|125.44 s|29.76 s|8.4%|53.3%|
|PG19|96.70 s|125.31 s|28.61 s|8.3%|53.4%|

About 99% of the extra time accrued before graph finalization. Concurrent execution finished both complete routes in 324.23 s on average, compared with 455.00 s for the sum of the solo routes. Track [time to finish both](results/azure-neo4j526-zstd-20261218/pair-times.csv) separately from per-route performance. Each trial started after a checkpoint. None completed another checkpoint during load. Manual VACUUM lock waits overlapped autovacuum on the edge table in three concurrent loads for approximately 0.75–1 s.

In [16 separate diagnostic loads](results/azure-neo4j526-zstd-20261218/contrasts.csv), each target ran each combination of codec and mid-load checkpoint twice. With a checkpoint, switching from `pglz` to `zstd` cut mean edge VACUUM time by 5.47 s on PG18 and 5.76 s on PG19. Mean load time fell by about 6.2 s and 5.7 s respectively. With no extra checkpoint, the load differences changed sign between trials. PG19 already used `zstd` in the earlier campaign. Its `pglz` runs here serve as controls.

### 3. Azure execution and fault drivers

Use a fresh campaign ID and resource groups per wave. Use one campaign ID for deployment, orchestration, collection and teardown. Run `deploy-azure-pod.sh --pod pod-a --wave wave1` and `orchestrate-pod.sh --pod pod-a --wave wave1` for each pod, then `collect-evidence.sh --wave wave1`. The shell scripts operate on dedicated test resources. Compare actual VM and disk inventory with the sizing plan before running a larger wave. Partial runs with `--skip-fault` are diagnostic only.

For Wave 3 and 4, select a fresh group per pod. Use `deploy-azure-pod.sh --dry-run` to compile Bicep and save `<pod>-preview.json`. The resolved parameter file supplies the preview, ARM validation and creation. Explicit overrides take precedence. Public SSH keys are omitted from receipts. Live deployment checks zone and regional/family vCPU headroom before reserving a group. It verifies actual VM size, zone, disk assignment, LUN, tier, capacity, IOPS, throughput and both container autoscale maxima. A failed deployment can still incur charges. Keep the ownership files for teardown.

`orchestrate-pod.sh` starts the matrix as a systemd service. Use one campaign per fresh environment. Keep the run ID, deployment receipt, SSH key, host key file and work directory. For established Bastion tunnels use `--bastion-port` for the loader and `--pg18-bastion-port` and `--pg19-bastion-port` for the targets, including during bootstrap. Use distinct local ports. The tunnels must already be open. During a disconnect, the service continues. Use `--reattach` with the original options to follow it without uploading or seeding again.

The monitor copies completed routes as their receipts appear. To recover work separately, use `collect-azure-pod.sh --pod pod-a --wave wave3 --ssh-key <key> --partial` with the same run ID. The final pass requires a successful remote exit and every pod receipt. Local and remote files are checked against receipt hashes and never replaced with conflicting content. The optional `--subset` transfer is for a successful diagnostic run. Use `collect-evidence.sh --clean-only` only for an explicitly clean matrix across all pods. The default collector always requires the full matrix.

- F1 kills the loader at the first observed checkpoint at or above 25%. F2 interrupts the source at 40%, F3 interrupts the target at 60% and F4 reboots the loader at 75%. Overshoot above ten percentage points fails. Each interruption must leave committed rows and remaining work. Recovery must use the same job, plan and physical graph. See the [per-route assignments](../docs/production_simulation_plan_en.md).
- For Wave 3 and 4 use `orchestrate-pod.sh --allow-loader-reboot` with the dedicated deployment. The bundled `azure_fault.py` checks Azure instance metadata, resource ID, run tags, role, route and job. The controller gives the loader a restricted key for the PG19 stop/start command on the private network. The key is generated on the loader and never leaves it. The operator key stays on the workstation.
- F2 for PostgreSQL, AGE and Neo4j stops the source container. F3 stops the dedicated PG19 container. Both check reachability before injection, require at least 45 seconds of refused connections, restart in a finally block with a separate systemd recovery timer, and check service readiness. For CSV and both Cosmos layouts, F2 instead blocks the job's source reads for 45 seconds in a `-tags simfault` build. The collector requires an acknowledgement from the failing reader. This tests reader failure only. It does not establish recovery from a regional or managed service outage.
- Before F4, the bundled driver persists `pending.json` and the reboot request. The enabled unit waits for the data mount and Docker. It checks the filesystem UUID, original software, run, VM and job identities, a changed boot ID, DB readiness and fixture hashes before resuming the one unfinished job without seeding again. A failed continuation can be retried from a completed stage boundary using `--allow-loader-reboot --continue-reboot`. A different boot, changed files or ambiguous partial command output requires investigation. Keep those artifacts and start a fresh trial if the interrupted command cannot be verified. A custom driver needs its own boot supervisor.
- Wave 3, Wave 4 and the rehearsal require a second resume with zero rows after fault recovery. Performance mode checks every route for correctness, telemetry, observed RSS below 2 GiB and consistent trial conditions. `distributions` covers 25 P2 or 21 P3 routes. `recoveryOnly` reports all 3 or 7 F4 routes, with pre-reboot observation bounds, the unsampled gap and the resume duration. The gap includes readiness and input verification. Peak measurements cannot rule out a spike during the gap.
- A site can override `PRODSIM_FAULT_DRIVER` with an executable on the loader accepting event, run ID, source, target and job UUID. F2/F3 return JSON with `jobId`, `service` (source or target), `unavailable: true` and measured `downMs` ≥ 45000. The interrupted load must also fail.
- `inject-fault.sh --scenario 429` is a separate Cosmos REST diagnostic. It supplies three synthetic throttles and measures actual retry waits with hashed request positions. It cannot establish the frequency of real throttling. Use a separate run ID for this diagnostic.
- A stage timeout defaults to 86400 seconds. Override `PRODSIM_STAGE_TIMEOUT` and `PRODSIM_FAULT_TIMEOUT` for long trials. The stage runner records wall-clock boundaries, monotonic durations, process peak RSS, block transfers and sampled temporary disk usage. Finalization is included in load or resume and reported separately as `finalizeMs`. Generation and seeding are outside those intervals. Cache reuse by the application is disabled. OS caches may be warm.
- Pass `--compare-run <other-id>` to collect repeated trials and report the median and range by stage. For a performance verdict use `--performance`. The default `azure_metrics.py` reads Linux completed read and write operations on the loader VM's dedicated `/data` mount across active stage windows. This includes other users of the disk, including parallel lanes. Do not sum lane IOPS. RSS covers all threads in each CLI process. Temporary space is sampled from the isolated job directory. Cosmos RU sums observed `x-ms-request-charge` response headers from the reader, including retries and checks. Seed traffic is separate. Preserve `charges.txt` with the stage counters. Override with a `PRODSIM_METRICS_DRIVER` executable on the loader, accepting run ID, job UUID, source, target, start and end nanoseconds. Its JSON must include `runId`, `jobId`, `startNs`, `endNs`, `diskIOPS`, `loaderPeakBytes`, `tempPeakBytes` and, on Cosmos, `requestUnits`. Capture all loader workers. Performance qualification requires repeated trials, measured resource data and peak loader usage below 2 GiB.

#### Isolated recovery drill

The [December drill](results/azure-p2-p3-plan-202701/drill.csv) passed all eight P0 cases including two loader reboots. See the [observations and limits](results/azure-p2-p3-plan-202701/README.ja.md#azureでの小規模な復旧試験).

Use a fresh `PRODSIM_RUN_ID` beginning with `drill-`, group `rg-pggql-$PRODSIM_RUN_ID-pod-b`, and `--wave drill --pod pod-b`. Deploy with a dedicated SSH key, a single administrator IPv4 /32 and Cosmos disabled. The rehearsal uses P0 and 500-row batches for PostgreSQL and AGE. Supply `--allow-loader-reboot` to the orchestrator only on this disposable group. Expect two loader reboots and two interruptions of each database role. Check all eight receipts with `collect-evidence.sh --wave drill` and tear down the owned group. This diagnostic cannot qualify P2 or P3. The normal Wave 3 and 4 default is 10,000 rows and four workers. Use `--batch-rows` for separate experiments.

#### P0 through Azure Bastion

The [18 December 2026 report](results/azure-p0-bastion-20261218/README.ja.md) and [20 validated routes](results/azure-p0-bastion-20261218/drill.csv) cover Pod A and the full Pod C rerun. All five loader reboots resumed automatically. The first Pod C attempt was excluded because retries masked the injected reader error. In the drill build only, this error now bypasses SDK and REST retries. Real throttles and transient service errors retain their normal retry policy.

The [P0 Cosmos DB rerun after the cursor fixes](results/azure-p0-cosmos-rc-20261219/README.ja.md) covers all 24 cases across `drill-c`, `drill-live` and `drill-geo`. In `drill-c`, each interruption now records `edgePosition` before resume. The four numeric fields identify the last contiguous edge batch, the scan unit, the number of documents consumed and the page length. The collector checks the final saved batch plus newly written and skipped batches against the published batch number. Older receipts without page positions remain readable. Raw continuation tokens are excluded from these observations.

The template provisions Bastion for `drill-a`, `drill-c`, `drill-live` and `drill-geo` only. For Wave 3 and Wave 4, plan the network and tunnels separately.

Use `--wave drill-a --pod pod-a` for the 12 CSV and Neo4j cases, or `--wave drill-c --pod pod-c` for the eight Cosmos cases. Each wave is complete on its own. Neither is part of the 126-case qualification matrix. Keep the same isolated run ID, matching `drill-*`, and private work directory through teardown. The group name is `rg-pggql-$PRODSIM_RUN_ID-$POD`. A fresh deployment creates three VMs, a Standard Bastion host with tunneling, and a dedicated Bastion subnet. The admin SSH rule is omitted. Pod C accepts Cosmos traffic from the source VM through its network security perimeter.

From the repository root, set `PRODSIM_RUN_ID`, `WAVE`, `POD` and `KEY` (the path to a dedicated SSH private key). Export `PRODSIM_RUN_ID` and keep `WORK_ROOT` private. Review the deployment preview before provisioning.

```sh
scripts=production-simulation/scripts
"$scripts/deploy-azure-pod.sh" --wave "$WAVE" --pod "$POD" --ssh-public-key "$KEY.pub" --dry-run
"$scripts/deploy-azure-pod.sh" --wave "$WAVE" --pod "$POD" --ssh-public-key "$KEY.pub"
```

If ARM succeeded but receipt creation was interrupted, repeat the original live command with `--recover-deployment`. This reads the original deployment, checks ownership, matches the parameters including the SSH public key, verifies the resources and records ARM duration. An existing receipt is never overwritten. Normal deployment timing also includes client work.

Use the [Azure Bastion native client](https://learn.microsoft.com/en-us/azure/bastion/native-client-linux) for all three hosts. For example, with `WAVE`, `POD` and `PRODSIM_RUN_ID` set as above, start each tunnel in its own terminal using the corresponding role and a distinct available local port. Keep the tunnels open until the final collection.

```sh
receipt="production-simulation/results/runs/$PRODSIM_RUN_ID/$WAVE/$POD-deployment.json"
# ROLE is sourceVm, targetPg18Vm or targetPg19Vm.
az network bastion tunnel -g "$(jq -r .resourceGroup "$receipt")" \
  -n "bastion-$WAVE" --target-resource-id "$(jq -r --arg role "$ROLE" '.[$role].vmId' "$receipt")" \
  --resource-port 22 --port "$PORT"
```

Set `SRC_PORT`, `PG18_PORT` and `PG19_PORT` to the three tunnel ports.

```sh
"$scripts/orchestrate-pod.sh" --wave "$WAVE" --pod "$POD" --ssh-key "$KEY" \
  --bastion-port "$SRC_PORT" --pg18-bastion-port "$PG18_PORT" --pg19-bastion-port "$PG19_PORT" \
  --allow-loader-reboot
"$scripts/collect-evidence.sh" --wave "$WAVE"
```

The drill reboots only the dedicated loader, once per source. The service verifies both databases on Pod A, or reads the metadata for both Cosmos containers with the VM identity on Pod C. The collector binds `F4-ready.json` to the job, boot and systemd invocation. Duplicate boots or invocations, missing checks and wrong response codes fail the wave. If you collect again with `collect-azure-pod.sh`, supply `--bastion-port "$SRC_PORT"` even after a reboot. Keep the original host key file. Teardown applies to every group owned by the run ID, so finish collection for all pods sharing it first.

#### Live Cosmos DB retries on P0

Use a fresh run ID beginning with `drill-` and the Bastion steps above with `WAVE=drill-live` and `POD=pod-c`. Deploy the default dedicated Pod C resources. This trial requires permissions to update container throughput. Start three tunnels and keep the local controller connected. Omit `--allow-loader-reboot`. The regular CLI build handles all eight cases without synthetic errors or VM reboots.

```sh
"$scripts/orchestrate-pod.sh" --wave "$WAVE" --pod "$POD" --ssh-key "$KEY" \
  --bastion-port "$SRC_PORT" --pg18-bastion-port "$PG18_PORT" --pg19-bastion-port "$PG19_PORT"
"$scripts/collect-evidence.sh" --wave "$WAVE"
```

For each source layout the controller seeds one container at a maximum of 10,000 RU/s and runs the following trials sequentially against PG18 and PG19.

1. `network` waits for committed rows, then rejects outgoing TCP port 443 packets for the load process's socket group using a temporary nftables table on the dedicated source VM. It removes the rule after 12 seconds. The port expires in the kernel after 20 seconds if the controller on the VM dies. The job must record rejected packets, multiple failed page reads during the cut and successful retries after restoration. SSH, metadata and PostgreSQL use different ports.
2. `live429` starts once the local controller has verified ownership, reduced that container's autoscale maximum to 1,000 RU/s and read it back. A disconnected controller can use `--reattach` with the original loader tunnel during the ten-minute wait. Caps stay reduced until the dedicated group is removed. No actual 429 means an incomplete trial.

The [19 December results](results/azure-p0-cosmos-live-20261219/README.ja.md) distinguish per-load REST document requests from all container queries in Azure Monitor. The collector checks `live.json`, `pages.jsonl`, the requested retry delay, the page fingerprint and the successful response. Only identifiers hashed for correlation are retained in the page log. Both cases require full verification, publication, a range digest and zero new rows on replay. These diagnostic runs are excluded from performance comparisons and the 126-case matrix.

#### Cosmos DB timeouts and regional failover on P0

Use a new `drill-geo-` run ID, `WAVE=drill-geo` and `POD=pod-c` with the deployment and three Bastion tunnels above. This drill provisions a single-write Cosmos DB account in West US 2 with a West US 3 replica. Both containers retain their 10,000 RU/s autoscale maximum. Service-managed failover is disabled. Use only disposable fixtures. [Forced failover](https://learn.microsoft.com/en-us/azure/cosmos-db/how-to-manage-database-account#perform-forced-failover-for-your-azure-cosmos-db-account) takes the account's original region offline and can lose unreplicated writes. The local controller needs permission for `az cosmosdb offline-region`. Keep it connected.

```sh
"$scripts/orchestrate-pod.sh" --wave "$WAVE" --pod "$POD" --ssh-key "$KEY" \
  --bastion-port "$SRC_PORT" --pg18-bastion-port "$PG18_PORT" --pg19-bastion-port "$PG19_PORT" \
  --allow-cosmos-failover
"$scripts/collect-evidence.sh" --wave "$WAVE"
```

* `timeout` runs each source and target separately. After the first committed batch the loader silently drops outbound TCP 443 traffic for that load's socket group for 330 seconds. The port expires after 390 seconds even if the runner is killed. The trace must include a timed-out page attempt lasting at least 25 seconds and a complete retry after restoration. A short TCP reset alone cannot pass.
* `region` runs four loads together so one account operation covers both layouts and both PostgreSQL versions. The input stays frozen. Each route checks P0 counts through the replica endpoint, commits rows and rejects connections to the original gateway for that process. The rule expires after 540 seconds. Only after all four jobs report a failed page does the local controller verify ownership, account topology and job IDs and request the outage. The application continues using the global endpoint. The collector checks the actual peer against regional DNS addresses, the same page fingerprint across retries, the promoted writer and the shared transition. Collect the evidence before deleting the dedicated group.

Use `--reattach` with the original run and acknowledgement if the controller disconnects. Preserve `geo-request.json` and `geo-switch.json` in the private run directory. Reattachment observes an existing request without issuing a second failover. These drills use the regular binary, require the same publication and replay checks as `drill-live` and do not count toward the 126 cases. See the [P0 timeout and regional recovery report](results/azure-p0-cosmos-geo-20261219/README.ja.md) for the observed retry delays and the separate connection pool recheck.

### 4. Teardown

Preserve the local `owners/` directory. `teardown-azure.sh --dry-run` lists the recorded scope in a dry-run file. `teardown-azure.sh --wave all` checks every recorded group against the active subscription, saved resource ID and unique creation tags before deletion. A failed query, timeout, remaining group or matching resource fails the run. Resolve deletion blockers in the dedicated environment and rerun the checks.

## Limits of the archived v1 results

The 103 historical PASS receipts consist of 9 local cases and 94 Azure cases. Azure has 70 clean and 24 fault records against 70 and 56 planned. Fourteen P2 records lack complete stage files. Ten P3 clean reports show zero writes, and some verification intervals exceed the recorded route duration. These records do not qualify first-load timings, recovery coverage, zero duplicates or memory limits. Preserve them for audit. The [December 2026 Azure revalidation](results/azure-20261217/README.ja.md) used v2 receipts for tiny, P0 and P1.
