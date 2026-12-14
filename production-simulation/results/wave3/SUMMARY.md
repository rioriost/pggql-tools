# Production Simulation Evidence Summary — `wave3`

- **Generated At**: `2026-12-14T13:51:33Z`
- **Results Directory**: `/Users/rifujita/Git_Managed/pggql-tools/production-simulation/results/wave3`
- **Total Routes Evaluated**: `20`
- **Overall Status**: `PASS`

| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |
| `pod-a-p2-csv-pg18-fault-F1` | `pod-a` | `P2` | `csv` | `pg18` | `fault-F1` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 1307149 | **PASS** |
| `pod-a-p2-csv-pg18` | `pod-a` | `P2` | `csv` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 1463938 | **PASS** |
| `pod-a-p2-csv-pg19` | `pod-a` | `P2` | `csv` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 1458780 | **PASS** |
| `pod-a-p2-neo4j44-pg18` | `pod-a` | `P2` | `neo4j44` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5121000 | **PASS** |
| `pod-a-p2-neo4j44-pg19` | `pod-a` | `P2` | `neo4j44` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5121773 | **PASS** |
| `pod-a-p2-neo4j526-pg18-fault-F3` | `pod-a` | `P2` | `neo4j526` | `pg18` | `fault-F3` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 4233475 | **PASS** |
| `pod-a-p2-neo4j526-pg18` | `pod-a` | `P2` | `neo4j526` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 4161438 | **PASS** |
| `pod-a-p2-neo4j526-pg19` | `pod-a` | `P2` | `neo4j526` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 4012658 | **PASS** |
| `pod-b-p2-age-pg18` | `pod-b` | `P2` | `age` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5490062 | **PASS** |
| `pod-b-p2-age-pg19-fault-F2` | `pod-b` | `P2` | `age` | `pg19` | `fault-F2` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 2950653 | **PASS** |
| `pod-b-p2-age-pg19` | `pod-b` | `P2` | `age` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5481619 | **PASS** |
| `pod-b-p2-postgres-pg18-fault-F1` | `pod-b` | `P2` | `postgres` | `pg18` | `fault-F1` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 4437000 | **PASS** |
| `pod-b-p2-postgres-pg18` | `pod-b` | `P2` | `postgres` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5638968 | **PASS** |
| `pod-b-p2-postgres-pg19` | `pod-b` | `P2` | `postgres` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5630437 | **PASS** |
| `pod-c-p2-cosmos-pg18-fault-F4` | `pod-c` | `P2` | `cosmos` | `pg18` | `fault-F4` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5283000 | **PASS** |
| `pod-c-p2-cosmos-pg18` | `pod-c` | `P2` | `cosmos` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5558447 | **PASS** |
| `pod-c-p2-cosmos-pg19` | `pod-c` | `P2` | `cosmos` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5577243 | **PASS** |
| `pod-c-p2-gremlin-pg18` | `pod-c` | `P2` | `gremlin` | `pg18` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5807086 | **PASS** |
| `pod-c-p2-gremlin-pg19-fault-F1` | `pod-c` | `P2` | `gremlin` | `pg19` | `fault-F1` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 4310398 | **PASS** |
| `pod-c-p2-gremlin-pg19` | `pod-c` | `P2` | `gremlin` | `pg19` | `clean` | 16000000 | 40000000 | 0/0 | `2a5e9177650de022...` | `2a5e9177650de022...` | `MATCH` | 5825937 | **PASS** |
