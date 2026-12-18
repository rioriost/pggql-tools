# pggql-tools 本番規模シミュレーション（tiny / P0 / P1 / P2 / P3）並列検証計画

本ドキュメントは、AGEFreighter の `production-simulation` シナリオと同等のサプライチェーン・プロパティグラフ（最大 1億6,000万ノード・4億エッジ＝計5億6,000万レコード）を用い、`pggql-tools` における **全サイズ（`tiny` / `P0` / `P1` / `P2` / `P3`）× 全ソース（7種）× 全ターゲット（PostgreSQL 18 / 19 + `pggql`）** の全組み合わせを Azure 上の VM および Azure Cosmos DB を用いて並列検証し、検証完了後に全 Azure リソースを確実に削除するための実行計画である。

---

## 1. 検証対象マトリクス（サイズ × ソース × ターゲット）

### 1.1 サイズ（フェーズ）定義（決定論的シード `seed = 20260829`）

AGEFreighter のサプライチェーンモデル（9頂点ラベル：`Supplier`, `Facility`, `Product`, `PurchaseOrder`, `Shipment`, `Lot`, `Location`, `Carrier`, `Customer`、9エッジタイプ：`SUPPLIES`, `PRODUCED_AT`, `PLACED_WITH`, `CONTAINS`, `FULFILLS`, `ORIGINATES_AT`, `DESTINED_FOR`, `CARRIED_BY`, `INCLUDED_IN`）を同一比率（Largest-Remainder 方式）でスケーリングする。

| フェーズ | スケール比 | ノード数 (Vertices) | エッジ数 (Edges) | 合計レコード数 | シャード数 | Range Digest リーフ数 (100k/leaf) | 目的・検証ゲート |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **`tiny`** | `0.0001%` | `160` | `400` | `560` | `4` | `18` | 全14ルートの接続・型変換・GQL クエリ・検証ハーネスのスモーク検証 |
| **`P0`** | `~0.08%` | `100,000` | `358,000` | `458,000` | `4` | `18` | Azure VNet/VM/Cosmos 基盤検証、チェックポイント記録と `SIGKILL` からの `resume` 検証 |
| **`P1`** | `1%` | `1,600,000` | `4,000,000` | `5,600,000` | `4` | `64` | 1% スケール正確性、ストリーミング Range Digest 全件一致、スループット・RU/IOPS 係数算出 |
| **`P2`** | `10%` | `16,000,000` | `40,000,000` | `56,000,000` | `4` | `561` | 10% スケール性能、4種障害注入（`process` / `source` / `target` / `loader-reboot`）からの完全復旧 |
| **`P3`** | `100%` | `160,000,000` | `400,000,000` | `560,000,000` | `8` | `5,600` | 本番フルスケール（5.6億レコード）Clean 移行＋連続2障害注入（Chained Multi-Fault）復旧検証 |

### 1.2 ソース一覧（全7種）

AGEFreighter の6ソースに加え、`pggql-tools` 固有の移行元である **Apache AGE (`age`)** を含めた全7ソースを対象とする。

| # | ソース識別子 | `pggql-tools` 設定 (`source.kind`) | バージョン / 構成 | キー・読み取り方式 |
| --- | --- | --- | --- | --- |
| 1 | **`csv`** | `kind: csv` | シャード分割 CSV（ヘッダ分離・RFC 4180 準拠） | `source_key` (`int64`)、ファイル＋行オフセットカーソル |
| 2 | **`postgres`** | `kind: postgres` | PostgreSQL `18` リレーショナルテーブル（9ノード表＋9エッジ表） | `readMode: keyset`（主キー `source_key` 順序シーク） |
| 3 | **`age`** | `kind: age` | PostgreSQL `18` + Apache AGE `1.7`（`ag_catalog` グラフ） | ラベル別テーブル `id`（`graphid`）キーセットシーク + `agtype` 厳密デコード |
| 4 | **`neo4j44`** | `kind: neo4j` | Neo4j Community `4.4.48`（Bolt v4.4） | ラベル別 `source_key` B-tree インデックス順序シーク |
| 5 | **`neo4j526`** | `kind: neo4j` | Neo4j Community `5.26.30`（Bolt v5） | ラベル別 `source_key` Range インデックス順序シーク |
| 6 | **`cosmos`** | `kind: cosmos` (`mode: nosql`) | Azure Cosmos DB for NoSQL | JSON Pointer 射影（`/source_key`, `/external_id` 等）＋継続トークン / キー境界再開 |
| 7 | **`gremlin`** | `kind: cosmos` (`mode: gremlin`) | Azure Cosmos DB Gremlin Backing Documents（NoSQL API 読み取り） | 頂点・エッジ混在コンテナからの Backing Document 解析＋パーティション認識エッジ解決 |

### 1.3 ターゲット一覧（全2種）

`pggql` はカスタム C 拡張（`shared_preload_libraries = 'pggql'`, `native-typed-v3` ストレージエンジン）であるため、Azure Linux VM 上のコンテナ／ネイティブ PostgreSQL インスタンス（Premium SSD v2 データディスク接続）をターゲットとする。

| # | ターゲット識別子 | バージョン / イメージ | ストレージ形式 |
| --- | --- | --- | --- |
| 1 | **`pg18`** | PostgreSQL `18` + `pggql 1.0.0` (`docker.io/rioriost/pggql:1.0.0-pg18`) | `native-typed-v3` (`gql.property_map` Tag 17/18/19/20/21 + `_adj_delta` CSR 圧縮) |
| 2 | **`pg19`** | PostgreSQL `19` + `pggql 1.0.0` (`docker.io/rioriost/pggql:1.0.0-pg19`) | `native-typed-v3` (`gql.property_map` Tag 17/18/19/20/21 + `_adj_delta` CSR 圧縮) |

### 1.4 全組み合わせ数（70ルート × クリーン／リカバリ ＝ 計126テストケース）

- **1フェーズあたりのルート数**: `7 ソース × 2 ターゲット (pg18, pg19) = 14 ルート`
- **全5フェーズ合計ルート数**: `5 フェーズ × 14 ルート = 70 ルート`
- **テストケース内訳（計 126 ケース）**:
  - **`tiny`**: 14 ルート × 1（Clean フルパイプライン：`plan` → `load` → `status` → `resume`（冪等性確認）→ `verify`（Tier 1/2/3）→ `publish` → `gql.query`）＝ **14 ケース**
  - **`P0`**: 14 ルート × 2（Clean + 25% 時点 `SIGKILL` からの同一 JobID `resume`）＝ **28 ケース**
  - **`P1`**: 14 ルート × 2（Clean + 25% 時点 `SIGKILL` からの同一 JobID `resume`）＝ **28 ケース**
  - **`P2`**: 14 ルート × 2（Clean + 4種障害注入リカバリ：`process` 25% / `source` 40% / `target` 60% / `loader-reboot` 75% を全14ルートに割り当て）＝ **28 ケース**
  - **`P3`**: 14 ルート × 2（Clean + 連続2障害注入リカバリ：`pg18` レーンは `25% SIGKILL + 40% source 再起動`、`pg19` レーンは `60% target 通信遮断 + 75% loader VM 再起動`）＝ **28 ケース**

---

## 2. 本番スケール実行に向けた `pggql-tools` 事前拡張（Phase 0：コード準備）

Azure 上で P1〜P3（560万〜5億6,000万レコード）を実行する前に、ローカルで以下の3点を実装・単体テストする（サブエージェント並列実装対象）。

1. **`pggql` 型体系に対応した決定論的データ生成器 (`production-simulation/cmd/fixturegen`)**
   - AGEFreighter のサプライチェーン分布（`seed = 20260829`、9頂点・9エッジ、32B/256B/2KiB/8KiB の可変長 UTF-8 テキスト、次数スキュー分布）を維持しつつ、`pggql` `native-typed-v3` の全5スカラー型タグを網羅するスキーマを生成する：
     - Tag 17 (`bool`): `active`
     - Tag 18 (`int64` 32-bit 範囲): `quantity`, `tier_code`
     - Tag 19 (`float64`): `score`, `distance_km`
     - Tag 20 (`string` UTF-8): `external_id` / `relationship_id`, `name`, `region`, `created_at`, `status`, `tags`, `description` / `notes`
     - Tag 21 (`decimal` / 32-bit 超 `int64`): `source_key`（32-bit 境界内外の `int64`）、`unit_price` / `total_amount` (`numeric(38,4)`)
2. **省メモリ・ストリーミング全件検証器 (`internal/verify` + `production-simulation/cmd/rangedigest`)**
   - 現在の `internal/verify/verifier.go` は全ノード・エッジを Go メモリ上の `map` に保持するため、`P2`（5,600万件）・`P3`（5.6億件）では OOM となる。また Tier 3 の `gql.query` 呼び出しに `1,000,000` 行上限が固定されている。
   - これを以下の通り拡張する：
     - **Tier 1（構造検証）**: SQL 集約クエリ（`<schema>.nodes`, `<schema>.edges`, `<schema>._adj_delta`, `pgt_meta.id_map`）とソース側のストリーミング集計により、メモリ使用量 $O(1)$ で件数・ラベルヒストグラム・入出次数一致を検証。
     - **Tier 2（内容・型タグ完全一致検証）**: `src_key` / `dst_node_id` の 100,000 件単位のキーセットレンジ（Leaf Range）ごとに正規化 SHA-256 ダイジェストと Merkle Root を計算するストリーミング方式を追加し、`P3`（5,600 リーフ）でもメモリ使用量を `< 2 GiB` に制限。
     - **Tier 3（GQL エンジン実行検証）**: グラフ規模に応じて `gql.query` の上限パラメータを動的拡大、またはラベル別の `MATCH (n:<Label>) RETURN n` / `MATCH ()-[e:<Type>]->() RETURN e` に分割してカウント一致を検証。
3. **Neo4j 4.4 / 5.26 高速キーセットシーク対応 (`internal/source/neo4j`)**
   - P2/P3 の 1.6億ノード・4億エッジに対して `AllNodesScan` を防ぐため、ラベル別のインデックス付き `source_key` レンジシーク、または内部 ID の直接レンジシーク（`WHERE id(n) > $last_id AND id(n) <= $upper_id`）をサポートし、1ページあたりの取得計算量を $O(1)$ に保つ。

---

## 3. Azure サブスクリプションクォータとマルチリージョン並列実行アーキテクチャ

### 3.1 サブスクリプション実測クォータ（`MCAPS-Hybrid-REQ-51508-2023-rifujita`）

事前確認済みの Azure Compute クォータは以下の通り：
- **`japaneast`**: リージョン総 vCPU 上限 **101 vCPU**（現在使用量 0）、各 VM ファミリ（`DSv5`, `DDSv5`, `ESv5`, `EDSv5`, `EBDSv5`, `DADSv5`, `EADSv5`）上限 **100 vCPU**
- **`eastus2`**: リージョン総 vCPU 上限 **100 vCPU**（現在使用量 0）
- **`westus2`**: リージョン総 vCPU 上限 **100 vCPU**（現在使用量 0）

### 3.2 3リージョン並列実行ポッド（Regional Execution Pods）

1リージョンあたりの 100 vCPU 上限を守りつつ最大並列度を得るため、ソースファミリー別に **3つの Azure リージョン（`japaneast`, `eastus2`, `westus2`）へ独立した検証ポッドを並列展開**する。各ポッドは閉域 VNet 内で完結し、リージョン間のデータ転送（クロスリージョン転送料・遅延）を一切発生させない。

```text
+-----------------------------------------------------------------------------------+
| Pod A: japaneast (最大 96 vCPU / 101 vCPU 枠)                                     |
|   担当ソース: neo4j44, neo4j526, csv                                              |
|   - Loader / CSV Generator VM (Standard_D16ds_v5: 16 vCPU, 64 GiB RAM)            |
|   - Neo4j 4.4.48 Source VM    (Standard_E16bds_v5: 16 vCPU, 128 GiB RAM, SSD v2)  |
|   - Neo4j 5.26.30 Source VM   (Standard_E16bds_v5: 16 vCPU, 128 GiB RAM, SSD v2)  |
|   - Target PG18 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   - Target PG19 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   合計: 80 vCPU (クォータ 101 vCPU 以内で余裕をもって同時稼働)                     |
+-----------------------------------------------------------------------------------+
| Pod B: eastus2 (最大 80 vCPU / 100 vCPU 枠)                                       |
|   担当ソース: postgres (PG18 リレーショナル), age (PG18 + Apache AGE 1.7)         |
|   - Loader / Verifier VM      (Standard_D16ds_v5: 16 vCPU, 64 GiB RAM)            |
|   - PG18 Relational Source VM (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   - PG18 + AGE 1.7 Source VM  (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   - Target PG18 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   - Target PG19 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   合計: 80 vCPU (クォータ 100 vCPU 以内)                                           |
+-----------------------------------------------------------------------------------+
| Pod C: westus2 (最大 48 vCPU / 100 vCPU 枠 + Azure Cosmos DB)                     |
|   担当ソース: cosmos (NoSQL JSON Pointer), gremlin (Gremlin Backing Docs)         |
|   - Loader / Cosmos Seeder VM (Standard_D16ds_v5: 16 vCPU, 64 GiB RAM)            |
|   - Azure Cosmos DB Account   (NoSQL API, Autoscale / High-RU Partitioned)        |
|     - Database: pggql_sim -> Containers: explicit_<phase>, gremlin_<phase>        |
|   - Target PG18 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   - Target PG19 + pggql VM    (Standard_E16ds_v5: 16 vCPU, 128 GiB RAM, SSD v2)   |
|   合計: 48 vCPU + Cosmos DB PaaS (クォータ 100 vCPU 以内)                          |
+-----------------------------------------------------------------------------------+
```

### 3.3 フェーズ別の VM / ディスク / Cosmos DB サイジング

コストとプロビジョニング時間を最小化するため、フェーズの規模に合わせて VM SKU とディスク容量を段階的にスケールさせる。

| フェーズ | レコード数 | Pod A/B/C 構成・VM SKU | データディスク (Premium SSD v2) | Cosmos DB 構成 (Pod C) |
| --- | ---: | --- | --- | --- |
| **`tiny` & `P0`** | `560` / `458,000` | Pod 統合可（`japaneast` 単一 VM 群でも実行可）：Loader `Standard_D8ds_v5` (8 vCPU)、Source VM `Standard_D8ds_v5` (8 vCPU)、Target PG18/PG19 VM `Standard_D8ds_v5` (8 vCPU) | 256 GiB (`3,000` IOPS / `250` MB/s) | Serverless または Autoscale `4,000`〜`10,000` RU/s |
| **`P1` (1%)** | `5,600,000` | 3 Pod 並列：Loader `Standard_D8ds_v5` (8 vCPU)、Source `Standard_E8ds_v5` (8 vCPU, 64 GiB)、Target PG18/PG19 `Standard_E8ds_v5` (8 vCPU, 64 GiB) | 512 GiB (`10,000` IOPS / `500` MB/s) | Autoscale / Provisioned `60,000` RU/s |
| **`P2` (10%)** | `56,000,000` | 3 Pod 並列：Loader `Standard_D16ds_v5` (16 vCPU, 64 GiB)、Source `Standard_E16bds_v5` (16 vCPU, 128 GiB)、Target PG18/PG19 `Standard_E16ds_v5` (16 vCPU, 128 GiB) | 2 TiB (`20,000` IOPS / `750` MB/s) | Partitioned Container `100,000` RU/s（投入完了後・検証完了後に即削除） |
| **`P3` (100%)** | `560,000,000` | 3 Pod 並列：Loader `Standard_D16ds_v5` (16 vCPU, 64 GiB)、Source `Standard_E16bds_v5` (16 vCPU, 128 GiB)、Target PG18/PG19 `Standard_E16ds_v5` (16 vCPU, 128 GiB) | 4 TiB (`40,000` IOPS / `1,000` MB/s) | 高スループット分散パーティション構成（注：下記 3.4 参照） |

### 3.4 Cosmos DB ソース（`cosmos` / `gremlin`）の大規模フェーズ（P2 / P3）における扱い

- **Tiny / P0 / P1 / P2**:
  - Azure Cosmos DB for NoSQL アカウント上に `explicit_<phase>`（NoSQL JSON Pointer 用）と `gremlin_<phase>`（Gremlin Backing Document 用）の2コンテナを作成し、Loader VM から並列 Bulk 投入した上で、`pg18` と `pg19` の両ターゲット向けの移行で同じ読み取り専用コンテナを順に使用する。
- **P3（5.6億ドキュメント）**:
  - 5.6億ドキュメント×2レイアウト（NoSQL + Gremlin = 11.2億ドキュメント）を Cosmos DB に書き込む場合、100,000 RU/s でもシード投入に数時間および高い RU コストを要する（そのため AGEFreighter でも P3 は Neo4j 4.4 / 5.26 のみにスコープを絞っていた）。
  - 本プランでは、P3 の Cosmos DB レーン（`cosmos` / `gremlin` × `pg18` / `pg19`）について：
    1. デフォルトではサブスクリプションの Cosmos DB 総 RU クォータ上限内で最大並列 Bulk Seed を行い、`pg18`、`pg19` の順に移行する。
    2. もし Azure サブスクリプションの Cosmos DB アカウントあたりの RU/s 上限またはストレージクォータ制限に達する場合は、コンテナ単位の段階投入＆即時削除（`explicit_p3` 検証完了→コンテナ削除→`gremlin_p3` 投入・検証）でクォータ内に収める。

---

## 4. 並列実行ウェーブ（Wave Schedule）と進行フロー

ローカルの Wave 0 を終えてから、Azure の全70ルート（126ケース）を Wave 1〜4 で段階的に実行する。独立したポッドは並列に動かし、同じポッド内では移行先を1つずつ検証する。各ウェーブの合格後に次へ進む。

```text
[Phase 0: ローカル準備 (3サブエージェント並列)]
  ├─ Agent 1: production-simulation/cmd/fixturegen & 7ソース Seeder 実装
  ├─ Agent 2: internal/verify ストリーミング Range Digest (Tier 1/2/3 大規模対応) & neo4j 最適化
  └─ Agent 3: production-simulation/infra (Bicep) & 並列オーケストレータスクリプト実装
       │
       ▼
[Wave 1: tiny + P0 統合並列検証 (14ルート tiny + 14ルート P0 = 42ケース)]
  ├─ Pod A (japaneast): csv, neo4j44, neo4j526  ──► Target PG18 → PG19
  ├─ Pod B (eastus2)  : postgres, age           ──► Target PG18 → PG19
  └─ Pod C (westus2)  : cosmos, gremlin         ──► Target PG18 → PG19
       │  (全42ケース PASS & Range Digest 一致確認)
       ▼
[Wave 2: P1 (560万レコード / 1% スケール) 並列検証 (14ルート × Clean/Resume = 28ケース)]
  ├─ Pod A (japaneast): csv, neo4j44, neo4j526  ──► Target PG18 → PG19
  ├─ Pod B (eastus2)  : postgres, age           ──► Target PG18 → PG19
  └─ Pod C (westus2)  : cosmos, gremlin         ──► Target PG18 → PG19
       │  (全28ケース PASS、64リーフ Range Digest 一致、P2 係数確認)
       ▼
[Wave 3: P2 (5,600万レコード / 10% スケール) 並列検証 (14ルート × Clean/4種障害 = 28ケース)]
  ├─ Pod A (japaneast): csv, neo4j44, neo4j526  ──► Target PG18 → PG19 (Clean + F1..F4 障害復旧)
  ├─ Pod B (eastus2)  : postgres, age           ──► Target PG18 → PG19 (Clean + F1..F4 障害復旧)
  └─ Pod C (westus2)  : cosmos, gremlin         ──► Target PG18 → PG19 (Clean + F1..F4 障害復旧)
       │  (全28ケース PASS、561リーフ Range Digest 一致)
       ▼
[Wave 4: P3 (5.6億レコード / 100% フルスケール) 並列検証 (14ルート × Clean/連続2障害 = 28ケース)]
  ├─ Pod A (japaneast): csv, neo4j44, neo4j526  ──► Target PG18 → PG19 (Clean + Chained 2-Fault)
  ├─ Pod B (eastus2)  : postgres, age           ──► Target PG18 → PG19 (Clean + Chained 2-Fault)
  └─ Pod C (westus2)  : cosmos, gremlin         ──► Target PG18 → PG19 (Clean + Chained 2-Fault)
       │
       ▼
[Teardown & Evidence Finalization: 全 Azure リソース削除 + 404 監査 + レポート確定]
```

### 4.1 同じポッドではPG18とPG19を単独実行する

移行先のVMが別々でも、同じポッドの両ジョブは移行元VMのCPUとディスクを共有する。[Neo4j 5.26のP1再検証](../production-simulation/results/azure-neo4j526-zstd-20261218/README.ja.md)では、単独実行にするとロードが同時実行よりPG18で平均29.76秒、PG19で28.61秒短くなった。差の約99%はグラフの最終処理より前に生じた。

[Wave 2の全28ケース](../production-simulation/results/azure-p1-solo-20261218/README.ja.md)では、単独実行2回が性能比較の条件を満たした。同じ版で同時実行1回と比べると、1件あたりの平均検証時間は116.1秒から80.5秒に短縮した。試験日程には両PGが完了するまでの時間を見込む。同じ移行元と試験種別で両PGを終えるまでの平均は294.2秒から442.1秒に延びた。P2・P3の所要時間は別途測定する。

1. ソースごとに一度だけデータを投入し、両PGの試験が終わるまで内容を固定する。
2. 通常移行はPG18で公開後の全件照合まで終えてからPG19を開始する。
3. P0〜P3では次に障害復旧試験をPG18、PG19の順で実行する。各移行内のワーカー数は維持する。

[実行スクリプトの標準設定](../production-simulation/README.md#target-scheduling)で上記の順序になる。競合の診断には別の実行IDを使い、`--parallel-targets` を指定する。この場合もP2・P3の障害復旧試験は単独で実行する。性能比較の `--performance` は、同時実行を指定した経路や同じポッド内で実行時間が重なった経路を除外し、該当する試行があれば比較を不成立とする。

---

## 5. 障害試験

本節と[実行手順](../production-simulation/README.md)をルート判定の基準とする。実行環境の構成案と実際の SKU・ディスクの記録は区別する。ローカル Wave 0 の9件は Azure 126件に含めない。

| 試験 | 障害を起こす時点 | 対象 |
|---|---|---|
| F1 | 25% でプロセスに SIGKILL | P0・P1 の全ルート。P2 の PG18 で F2 対象外の4種類 |
| F2 | 40% で移行元を45秒以上停止 | P2 の PG18 で postgres、neo4j44、cosmos |
| F3 | 60% で移行先を45秒以上停止 | P2 の PG19 で F4 対象外の4種類 |
| F4 | 75% でローダー VM を再起動 | P2 の PG19 で age、neo4j526、gremlin |

P3 は全移行元で PG18 に F1 → F2、PG19 に F3 → F4 を同一ジョブで連続して適用する。F4 は再起動前後の boot ID を照合する。Cosmos の合成 HTTP 429 は独立の補助試験とする。

## 6. 合格基準

- 実行ごとに新しいグラフを作成する。初回は全件書き込み、冪等性試験は書き込みゼロ、障害後は確定分を除く残量の書き込みを必須とする。
- 構造・全件多重集合・GQL 実行を確認し、公開後に別途レンジを照合する。各ラベル・辺種別で10万件ごとにリーフを区切る。Gremlin ではパーティションと ID を含める。
- [検証スクリプト](../production-simulation/scripts/evidence.py)で予定ルートと工程原本の全件を再検査する。未測定値はゼロ扱いしない。所要時間の比較には同一条件での複数試行と実測の資源記録が必要。性能の判定は `--performance` で区別する。
- [記録形式v4](../production-simulation/README.md#2-evidence-v4)ではロード・再開・検証の工程別実時間を `phaseNs` に保存し、各コマンドの前後に移行先のPostgreSQL統計を採取する。最終処理はロード時間に含まれる。再開時に省略した工程は集計から外し、再起動や統計リセットをまたぐ差分は欠測として扱う。[P1の調査](../production-simulation/results/load-timing-20261218/README.ja.md)と同様、統計更新の時間とロード全体の差を分けて評価する。
- [Neo4j 5.26の追加調査](../production-simulation/results/azure-neo4j526-load-20261218/README.ja.md)を受け、両PGでWAL圧縮を `zstd` に統一する。移行元VMのCPU使用率、CPU待ち、移行先のチェックポイント、WAL、VACUUMの進捗を約250ミリ秒間隔で記録する。同時実行の各経路で観測したVM全体の値は合算しない。

## 7. Azure の後片付け

実行 ID と所有権記録を維持し、サブスクリプション、リソース ID、タグを全件照合してから該当グループを削除する。一覧の取得失敗や残存リソースがあれば完了扱いにしない。
