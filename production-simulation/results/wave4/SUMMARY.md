# Production Simulation Evidence Summary — `wave4`

- **Generated At**: `2026-12-15T18:41:40Z`
- **Results Directory**: `/Users/rifujita/Git_Managed/pggql-tools/production-simulation/results/wave4`
- **Total Routes Evaluated**: `20`
- **Overall Status**: `PASS`

| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |
| `pod-a-p3-csv-pg18-fault-F1` | `pod-a` | `P3` | `csv` | `pg18` | `fault-F1` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 8748071 | **PASS** |
| `pod-a-p3-csv-pg18` | `pod-a` | `P3` | `csv` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 6250638 | **PASS** |
| `pod-a-p3-csv-pg19` | `pod-a` | `P3` | `csv` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 6260470 | **PASS** |
| `pod-a-p3-neo4j44-pg18` | `pod-a` | `P3` | `neo4j44` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 1769942 | **PASS** |
| `pod-a-p3-neo4j44-pg19` | `pod-a` | `P3` | `neo4j44` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 1779745 | **PASS** |
| `pod-a-p3-neo4j526-pg18-fault-F3` | `pod-a` | `P3` | `neo4j526` | `pg18` | `fault-F3` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 9216446 | **PASS** |
| `pod-a-p3-neo4j526-pg18` | `pod-a` | `P3` | `neo4j526` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 10450749 | **PASS** |
| `pod-a-p3-neo4j526-pg19` | `pod-a` | `P3` | `neo4j526` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 10440559 | **PASS** |
| `pod-b-p3-age-pg18` | `pod-b` | `P3` | `age` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 6102270 | **PASS** |
| `pod-b-p3-age-pg19-fault-F2` | `pod-b` | `P3` | `age` | `pg19` | `fault-F2` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 8785234 | **PASS** |
| `pod-b-p3-age-pg19` | `pod-b` | `P3` | `age` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 6100993 | **PASS** |
| `pod-b-p3-postgres-pg18-fault-F1` | `pod-b` | `P3` | `postgres` | `pg18` | `fault-F1` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 9234493 | **PASS** |
| `pod-b-p3-postgres-pg18` | `pod-b` | `P3` | `postgres` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 3723367 | **PASS** |
| `pod-b-p3-postgres-pg19` | `pod-b` | `P3` | `postgres` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 3726545 | **PASS** |
| `pod-c-p3-cosmos-pg18-fault-F4` | `pod-c` | `P3` | `cosmos` | `pg18` | `fault-F4` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 9319917 | **PASS** |
| `pod-c-p3-cosmos-pg18` | `pod-c` | `P3` | `cosmos` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 2465672 | **PASS** |
| `pod-c-p3-cosmos-pg19` | `pod-c` | `P3` | `cosmos` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 2458323 | **PASS** |
| `pod-c-p3-gremlin-pg18` | `pod-c` | `P3` | `gremlin` | `pg18` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 10771392 | **PASS** |
| `pod-c-p3-gremlin-pg19-fault-F1` | `pod-c` | `P3` | `gremlin` | `pg19` | `fault-F1` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 7837858 | **PASS** |
| `pod-c-p3-gremlin-pg19` | `pod-c` | `P3` | `gremlin` | `pg19` | `clean` | 160000000 | 400000000 | 0/0 | `06284d15ab2b07fc...` | `06284d15ab2b07fc...` | `MATCH` | 10770432 | **PASS** |
