# Production Simulation Evidence Summary — `wave2`

- **Generated At**: `2026-12-14T05:30:45Z`
- **Results Directory**: `/Users/rifujita/Git_Managed/pggql-tools/production-simulation/results/wave2`
- **Total Routes Evaluated**: `20`
- **Overall Status**: `PASS`

| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |
| `pod-a-p1-csv-pg18-fault-F1` | `pod-a` | `P1` | `csv` | `pg18` | `fault-F1` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1764810 | **PASS** |
| `pod-a-p1-csv-pg18` | `pod-a` | `P1` | `csv` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1801260 | **PASS** |
| `pod-a-p1-csv-pg19` | `pod-a` | `P1` | `csv` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1779072 | **PASS** |
| `pod-a-p1-neo4j44-pg18` | `pod-a` | `P1` | `neo4j44` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1826447 | **PASS** |
| `pod-a-p1-neo4j44-pg19` | `pod-a` | `P1` | `neo4j44` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1740185 | **PASS** |
| `pod-a-p1-neo4j526-pg18-fault-F3` | `pod-a` | `P1` | `neo4j526` | `pg18` | `fault-F3` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1916593 | **PASS** |
| `pod-a-p1-neo4j526-pg18` | `pod-a` | `P1` | `neo4j526` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1816741 | **PASS** |
| `pod-a-p1-neo4j526-pg19` | `pod-a` | `P1` | `neo4j526` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1640901 | **PASS** |
| `pod-b-p1-age-pg18` | `pod-b` | `P1` | `age` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1563244 | **PASS** |
| `pod-b-p1-age-pg19-fault-F2` | `pod-b` | `P1` | `age` | `pg19` | `fault-F2` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1532226 | **PASS** |
| `pod-b-p1-age-pg19` | `pod-b` | `P1` | `age` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1511845 | **PASS** |
| `pod-b-p1-postgres-pg18-fault-F1` | `pod-b` | `P1` | `postgres` | `pg18` | `fault-F1` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1499922 | **PASS** |
| `pod-b-p1-postgres-pg18` | `pod-b` | `P1` | `postgres` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1504426 | **PASS** |
| `pod-b-p1-postgres-pg19` | `pod-b` | `P1` | `postgres` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1478028 | **PASS** |
| `pod-c-p1-cosmos-pg18-fault-F4` | `pod-c` | `P1` | `cosmos` | `pg18` | `fault-F4` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 2044438 | **PASS** |
| `pod-c-p1-cosmos-pg18` | `pod-c` | `P1` | `cosmos` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1917017 | **PASS** |
| `pod-c-p1-cosmos-pg19` | `pod-c` | `P1` | `cosmos` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1781599 | **PASS** |
| `pod-c-p1-gremlin-pg18` | `pod-c` | `P1` | `gremlin` | `pg18` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1749094 | **PASS** |
| `pod-c-p1-gremlin-pg19-fault-F1` | `pod-c` | `P1` | `gremlin` | `pg19` | `fault-F1` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 2195158 | **PASS** |
| `pod-c-p1-gremlin-pg19` | `pod-c` | `P1` | `gremlin` | `pg19` | `clean` | 1600000 | 4000000 | 0/0 | `99389811242ec349...` | `99389811242ec349...` | `MATCH` | 1752251 | **PASS** |
