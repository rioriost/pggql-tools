# `pggql-tools` Production-Scale Simulation (`tiny` / `P0` / `P1` / `P2` / `P3`)

This directory contains the Azure Infrastructure-as-Code (Bicep) templates and parallel wave orchestration scripts for qualifying `pggql-tools` across all combinations of **5 scales (`tiny`, `P0`, `P1`, `P2`, `P3`) × 7 sources (`csv`, `postgres`, `age`, `neo4j44`, `neo4j526`, `cosmos`, `gremlin`) × 2 targets (`pg18`, `pg19`)**.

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
    ├── common.sh                        # Shared logging, SHA-256, receipt writer, container runtime detection
    ├── run-wave0-local.sh               # Local Wave 0 E2E smoke + fault-resume validation (tiny fixture)
    ├── deploy-azure-pod.sh              # Provisions a Pod in Azure and writes <pod>-deployment.json
    ├── bootstrap-vm.sh                  # Formats/mounts /data (XFS, noatime) and starts source/target containers
    ├── run-pod-matrix.sh                # Runs (scale, source, target) routes in parallel across pg18 & pg19
    ├── inject-fault.sh                  # Deterministic fault injection (F1 SIGKILL, F2 source, F3 target, F4 reboot)
    ├── collect-evidence.sh              # Aggregates JSON receipts into SUMMARY.md and verifies RootSHA256 parity
    └── teardown-azure.sh                # Deletes all simulation resource groups, verifies 404/empty, writes receipt
```

---

## Regional Pod Architecture (Within 100 vCPU / Region Quota)

| Pod | Resource Group | Azure Region | Assigned Sources | Targets (Parallel) | VM Allocation (48 vCPU / 100 vCPU Cap) |
| --- | --- | --- | --- | --- | --- |
| **`pod-a`** | `rg-pggql-sim-pod-a-jpe` | `japaneast` | `csv`, `neo4j44`, `neo4j526` | `pg18`, `pg19` | `source-vm` (`Standard_E16bds_v5`) + `target-pg18-vm` (`Standard_E16ds_v5`) + `target-pg19-vm` (`Standard_E16ds_v5`) |
| **`pod-b`** | `rg-pggql-sim-pod-b-eus2` | `eastus2` | `postgres`, `age` | `pg18`, `pg19` | `source-vm` (`Standard_E16ds_v5`) + `target-pg18-vm` (`Standard_E16ds_v5`) + `target-pg19-vm` (`Standard_E16ds_v5`) |
| **`pod-c`** | `rg-pggql-sim-pod-c-wus2` | `westus2` | `cosmos`, `gremlin` | `pg18`, `pg19` | `source-vm` (`Standard_D16ds_v5`) + `target-pg18-vm` (`Standard_E16ds_v5`) + `target-pg19-vm` (`Standard_E16ds_v5`) + Cosmos DB |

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

### 2. Evidence v2

Set a fresh `PRODSIM_RUN_ID` per trial and keep it across all pods in the campaign. The local launcher generates one if omitted. Reports go to `results/runs/<run>/<wave>/<route>/` with a sibling `<route>-receipt.json`. The launcher refuses to reuse a route directory. It preserves the loaded graph. Provision storage for independent clean and recovery graphs. Keep these files private since plans contain connection environment names and source paths.

Each receipt hashes the raw artifacts. Its own SHA-256 uses Python JSON with sorted keys and compact separators, excluding the checksum field. This detects accidental edits. It cannot authenticate an author. The collector independently checks job and graph identity, plan hashes, deadlines, counts, current verification, publication, actual range roots and fault observations. Missing reports, duplicate attempts and partial matrices fail. The local Wave 0 is separate from 42, 28, 28 and 28 planned Azure routes.

```sh
export PRODSIM_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
./production-simulation/scripts/run-wave0-local.sh
./production-simulation/scripts/collect-evidence.sh --wave wave0
```

The simulator uses seed 20260829. The shard counts are 4, 4, 4, 4 and 8. The corresponding leaf counts are 18, 18, 64, 561 and 5600. Each label or edge type starts a new sequence of 100,000-row leaves. The range root hashes the ordered leaf metadata and digests. It differs from the CSV fixture hash. Gremlin includes partition and document IDs. Recompute [reference values](scripts/roots.json) with `go run ./production-simulation/reference tiny 4` and `GREMLIN=1 go run ./production-simulation/reference tiny 4`. The reference implementation shares fixture generation with the simulator.

### 3. Azure execution and fault drivers

Use a fresh campaign ID and resource groups per wave. Use one campaign ID for deployment, orchestration, collection and teardown. Run `deploy-azure-pod.sh --pod pod-a --wave wave1` and `orchestrate-pod.sh --pod pod-a --wave wave1` for each pod, then `collect-evidence.sh --wave wave1`. The shell scripts operate on dedicated test resources. Compare actual VM and disk inventory with the sizing plan before running a larger wave. Partial runs with `--skip-fault` are diagnostic only.

If the SSH monitor disconnects, keep the run ID, deployment receipt, SSH key, known hosts and work directory. Once the remote command finishes, use `collect-azure-pod.sh --pod pod-a --wave wave2 --ssh-key <key>` to recover completed artifacts without reseeding. The script checks the remote exit code, pinned host key, run ownership and raw reports. To use an established Azure Bastion tunnel to the loader, append `--bastion-port <local-port>`. The same option works on `orchestrate-pod.sh --continue-reboot` after F4. No new inbound SSH rule is required.

- F1 kills the loader at the first observed checkpoint at or above 25%. F2 interrupts the source at 40%, F3 interrupts the target at 60% and F4 reboots the loader at 75%. Overshoot above ten percentage points fails. Each interruption must leave committed rows and remaining work. Recovery must use the same job, plan and physical graph. See the [per-route assignments](../docs/production_simulation_plan_en.md).
- For Wave 3 and 4 use `orchestrate-pod.sh --allow-loader-reboot` with the dedicated deployment. The bundled `azure_fault.py` checks Azure instance metadata, resource ID, run tags, role, route and job. The controller gives the loader a restricted key for the PG19 stop/start command on the private network. The key is generated on the loader and never leaves it. The operator key stays on the workstation.
- F2 for PostgreSQL, AGE and Neo4j stops the source container. F3 stops the dedicated PG19 container. Both check reachability before injection, require at least 45 seconds of refused connections, restart in a finally block with a separate systemd recovery timer, and check service readiness. For CSV and both Cosmos layouts, F2 instead blocks the job's source reads for 45 seconds in a `-tags simfault` build. The collector requires an acknowledgement from the failing reader. This tests reader failure only. It does not establish recovery from a regional or managed service outage.
- F4 persists `pending.json` and the reboot request before restarting the loader VM. After it boots, rerun `orchestrate-pod.sh` for the same run, pod, SSH key and wave with `--allow-loader-reboot --continue-reboot`. Repeat at every F4. The script checks the changed boot ID and binary digests, resumes the pending job without reseeding and proceeds to the next source. Missing SSH status by itself cannot prove a reboot. The interrupted process has a pre-reboot high-water sample only. F4 is excluded from performance qualification.
- A site can override `PRODSIM_FAULT_DRIVER` with an executable on the loader accepting event, run ID, source, target and job UUID. F2/F3 return JSON with `jobId`, `service` (source or target), `unavailable: true` and measured `downMs` ≥ 45000. The interrupted load must also fail.
- `inject-fault.sh --scenario 429` is a separate Cosmos REST diagnostic. It supplies three synthetic throttles and measures actual retry waits with hashed request positions. It cannot establish the frequency of real throttling. Use a separate run ID for this diagnostic.
- A stage timeout defaults to 86400 seconds. Override `PRODSIM_STAGE_TIMEOUT` and `PRODSIM_FAULT_TIMEOUT` for long trials. The stage runner records wall-clock boundaries, monotonic durations, process peak RSS, block transfers and sampled temporary disk usage. Finalization is included in load or resume and reported separately as `finalizeMs`. Generation and seeding are outside those intervals. Cache reuse by the application is disabled. OS caches may be warm.
- Pass `--compare-run <other-id>` to collect repeated trials and report the median and range by stage. For a performance verdict use `--performance`. The default `azure_metrics.py` reads Linux completed read and write operations on the loader VM's dedicated `/data` mount across active stage windows. This includes other users of the disk, including parallel lanes. Do not sum lane IOPS. RSS covers all threads in each CLI process. Temporary space is sampled from the isolated job directory. Cosmos RU sums observed `x-ms-request-charge` response headers from the reader, including retries and checks. Seed traffic is separate. Preserve `charges.txt` with the stage counters. Override with a `PRODSIM_METRICS_DRIVER` executable on the loader, accepting run ID, job UUID, source, target, start and end nanoseconds. Its JSON must include `runId`, `jobId`, `startNs`, `endNs`, `diskIOPS`, `loaderPeakBytes`, `tempPeakBytes` and, on Cosmos, `requestUnits`. Capture all loader workers. Performance qualification requires repeated trials, measured resource data and peak loader usage below 2 GiB.

### 4. Teardown

Preserve the local `owners/` directory. `teardown-azure.sh --dry-run` lists the recorded scope in a dry-run file. `teardown-azure.sh --wave all` checks every recorded group against the active subscription, saved resource ID and unique creation tags before deletion. A failed query, timeout, remaining group or matching resource fails the run. Resolve deletion blockers in the dedicated environment and rerun the checks.

## Limits of the archived v1 results

The 103 historical PASS receipts consist of 9 local cases and 94 Azure cases. Azure has 70 clean and 24 fault records against 70 and 56 planned. Fourteen P2 records lack complete stage files. Ten P3 clean reports show zero writes, and some verification intervals exceed the recorded route duration. These records do not qualify first-load timings, recovery coverage, zero duplicates or memory limits. Preserve them for audit. Only new v2 runs can satisfy the collector.
