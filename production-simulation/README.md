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
    ├── inject-fault.sh                  # Deterministic fault injection (F1 SIGKILL, F2 target, F3 source, F4 429)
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

Every resource provisioned by `infra/main.bicep` is tagged with:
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

Builds `bin/pggql-tools` and `bin/pggql-sim`, generates the deterministic `tiny` Supply-Chain fixture (`seed = 20260829`), launches local `rioriost/pggql:1.0.0-rc3-pg18` and `rioriost/pggql:1.0.0-rc3-pg19` containers via Apple `container` CLI or `docker`, runs `csv` and `postgres` (plus `age` when available) migrations and fault-injection resume (`F1`), and emits verified JSON receipts under `production-simulation/results/wave0/`.

### 2. Waves 1–4: Parallel Multi-Region Azure Execution

```bash
# Deploy Pods A, B, and C in parallel across japaneast, eastus2, and westus2
./production-simulation/scripts/deploy-azure-pod.sh --pod pod-a --wave wave1 &
./production-simulation/scripts/deploy-azure-pod.sh --pod pod-b --wave wave1 &
./production-simulation/scripts/deploy-azure-pod.sh --pod pod-c --wave wave1 &
wait

# Execute Pod route matrices in parallel across pg18 and pg19 targets
./production-simulation/scripts/run-pod-matrix.sh --pod pod-a --wave wave1 &
./production-simulation/scripts/run-pod-matrix.sh --pod pod-b --wave wave1 &
./production-simulation/scripts/run-pod-matrix.sh --pod pod-c --wave wave1 &
wait

# Collect and verify RootSHA256 evidence across all routes in the wave
./production-simulation/scripts/collect-evidence.sh --wave wave1
```

### 3. Mandatory Teardown & Zero-Orphan Verification

```bash
./production-simulation/scripts/teardown-azure.sh --wave all
```

Deletes `rg-pggql-sim-pod-a-jpe`, `rg-pggql-sim-pod-b-eus2`, and `rg-pggql-sim-pod-c-wus2`, polls until `az group exists` returns `false` for all three groups, verifies zero remaining resources via `az resource list`, and writes a signed teardown receipt to `production-simulation/results/teardown-receipt.json`.
