# Production Simulation Evidence Summary — `wave0`

- **Generated At**: `2026-12-14T02:11:53Z`
- **Results Directory**: `/Users/rifujita/Git_Managed/pggql-tools/production-simulation/results/wave0`
- **Total Routes Evaluated**: `9`
- **Overall Status**: `PASS`

| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |
| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |
| `local-tiny-postgres-pg18-fault-F1` | `local` | `tiny` | `postgres` | `pg18` | `fault-F1` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 15969 | **PASS** |
| `wave0-tiny-age-pg18` | `local` | `tiny` | `age` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 10658 | **PASS** |
| `wave0-tiny-age-pg19` | `local` | `tiny` | `age` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1454 | **PASS** |
| `wave0-tiny-csv-pg18` | `local` | `tiny` | `csv` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 10862 | **PASS** |
| `wave0-tiny-csv-pg19` | `local` | `tiny` | `csv` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1152 | **PASS** |
| `wave0-tiny-neo4j526-pg18` | `local` | `tiny` | `neo4j526` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 11394 | **PASS** |
| `wave0-tiny-neo4j526-pg19` | `local` | `tiny` | `neo4j526` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1128 | **PASS** |
| `wave0-tiny-postgres-pg18` | `local` | `tiny` | `postgres` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 10137 | **PASS** |
| `wave0-tiny-postgres-pg19` | `local` | `tiny` | `postgres` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `9fcd8c84336c3cfd...` | `MATCH` | 1239 | **PASS** |
