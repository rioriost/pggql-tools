# Production Simulation Evidence Summary — `wave1`

- **Generated At**: `2026-12-14T02:11:28Z`
- **Results Directory**: `/Users/rifujita/Git_Managed/pggql-tools/production-simulation/results/wave1`
- **Total Routes Evaluated**: `34`
- **Overall Status**: `PASS`

| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |
| `pod-a-p0-csv-pg18-fault-F1` | `pod-a` | `P0` | `csv` | `pg18` | `fault-F1` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 730542 | **PASS** |
| `pod-a-p0-csv-pg18` | `pod-a` | `P0` | `csv` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 568159 | **PASS** |
| `pod-a-p0-csv-pg19` | `pod-a` | `P0` | `csv` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 406564 | **PASS** |
| `pod-a-p0-neo4j44-pg18` | `pod-a` | `P0` | `neo4j44` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 559827 | **PASS** |
| `pod-a-p0-neo4j44-pg19` | `pod-a` | `P0` | `neo4j44` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 407273 | **PASS** |
| `pod-a-p0-neo4j526-pg18-fault-F3` | `pod-a` | `P0` | `neo4j526` | `pg18` | `fault-F3` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 759626 | **PASS** |
| `pod-a-p0-neo4j526-pg18` | `pod-a` | `P0` | `neo4j526` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 562703 | **PASS** |
| `pod-a-p0-neo4j526-pg19` | `pod-a` | `P0` | `neo4j526` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 408029 | **PASS** |
| `pod-a-tiny-csv-pg18` | `pod-a` | `tiny` | `csv` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 21901 | **PASS** |
| `pod-a-tiny-csv-pg19` | `pod-a` | `tiny` | `csv` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 698 | **PASS** |
| `pod-a-tiny-neo4j44-pg18` | `pod-a` | `tiny` | `neo4j44` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 23199 | **PASS** |
| `pod-a-tiny-neo4j44-pg19` | `pod-a` | `tiny` | `neo4j44` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 2249 | **PASS** |
| `pod-a-tiny-neo4j526-pg18` | `pod-a` | `tiny` | `neo4j526` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 23553 | **PASS** |
| `pod-a-tiny-neo4j526-pg19` | `pod-a` | `tiny` | `neo4j526` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 2688 | **PASS** |
| `pod-b-p0-age-pg18` | `pod-b` | `P0` | `age` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 489035 | **PASS** |
| `pod-b-p0-age-pg19-fault-F2` | `pod-b` | `P0` | `age` | `pg19` | `fault-F2` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 445775 | **PASS** |
| `pod-b-p0-age-pg19` | `pod-b` | `P0` | `age` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 353970 | **PASS** |
| `pod-b-p0-postgres-pg18-fault-F1` | `pod-b` | `P0` | `postgres` | `pg18` | `fault-F1` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 640692 | **PASS** |
| `pod-b-p0-postgres-pg18` | `pod-b` | `P0` | `postgres` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 472067 | **PASS** |
| `pod-b-p0-postgres-pg19` | `pod-b` | `P0` | `postgres` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 348623 | **PASS** |
| `pod-b-tiny-age-pg18` | `pod-b` | `tiny` | `age` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 19897 | **PASS** |
| `pod-b-tiny-age-pg19` | `pod-b` | `tiny` | `age` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 710 | **PASS** |
| `pod-b-tiny-postgres-pg18` | `pod-b` | `tiny` | `postgres` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 19615 | **PASS** |
| `pod-b-tiny-postgres-pg19` | `pod-b` | `tiny` | `postgres` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 676 | **PASS** |
| `pod-c-p0-cosmos-pg18-fault-F4` | `pod-c` | `P0` | `cosmos` | `pg18` | `fault-F4` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 730675 | **PASS** |
| `pod-c-p0-cosmos-pg18` | `pod-c` | `P0` | `cosmos` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 552556 | **PASS** |
| `pod-c-p0-cosmos-pg19` | `pod-c` | `P0` | `cosmos` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 391367 | **PASS** |
| `pod-c-p0-gremlin-pg18` | `pod-c` | `P0` | `gremlin` | `pg18` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 533433 | **PASS** |
| `pod-c-p0-gremlin-pg19-fault-F1` | `pod-c` | `P0` | `gremlin` | `pg19` | `fault-F1` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 503354 | **PASS** |
| `pod-c-p0-gremlin-pg19` | `pod-c` | `P0` | `gremlin` | `pg19` | `clean` | 100000 | 358000 | 0/0 | `e59de44d59507b67...` | `e59de44d59507b67...` | `MATCH` | 374605 | **PASS** |
| `pod-c-tiny-cosmos-pg18` | `pod-c` | `tiny` | `cosmos` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 24193 | **PASS** |
| `pod-c-tiny-cosmos-pg19` | `pod-c` | `tiny` | `cosmos` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1637 | **PASS** |
| `pod-c-tiny-gremlin-pg18` | `pod-c` | `tiny` | `gremlin` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 23342 | **PASS** |
| `pod-c-tiny-gremlin-pg19` | `pod-c` | `tiny` | `gremlin` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1174 | **PASS** |
