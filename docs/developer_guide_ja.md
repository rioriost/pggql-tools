# pggql-tools 開発者＆アーキテクチャガイド

[English](developer_guide_en.md) | **日本語** | [README](../README.ja.md)

本ガイドでは、**pggql-tools** のパッケージ別内部アーキテクチャ、`internal/target/pggql/writer.go` と PostgreSQL 18 / 19 上の `pggql`（`pg_gql`）`native-typed-v3` ストレージエンジンとの連携仕様、新規 `source.Reader`（`SourceReader`）コネクタの実装手順、ローカルおよび Azure クラウドを用いた E2E テスト手順、ならびにリリース・パッケージングワークフローを解説します。

---

## 目次

1. [パッケージ別アーキテクチャ](#1-パッケージ別アーキテクチャ)
2. [ターゲット Writer の内部構造 (`internal/target/pggql/writer.go`)](#2-ターゲット-writer-の内部構造-internaltargetpggqlwritergo)
3. [新規 `source.SourceReader` コネクタの実装方法](#3-新規-sourcesourcereader-コネクタの実装方法)
4. [ローカル E2E テスト (Apple Container `container` & Docker)](#4-ローカル-e2e-テスト-apple-container-container--docker)
5. [Azure Cosmos DB クラウド E2E テスト (`infra/main.bicep`)](#5-azure-cosmos-db-クラウド-e2e-テスト-inframainbicep)
6. [リリース＆マルチプラットフォーム・パッケージング](#6-リリースマルチプラットフォームパッケージング)

---

## 1. パッケージ別アーキテクチャ

本リポジトリは `cmd/pggql-tools` および `internal/` 配下に責務ごとに分離されたモジュラーな Go パッケージ構成を採用しています。

```text
pggql-tools/
├── cmd/pggql-tools/
│   └── main.go                       # CLI エントリポイント (plan, load, resume, verify, publish, status, version)
├── internal/
│   ├── model/                        # 正規化データモデル、MIG-01 スカラー値、MIG-02 キー符号化、SHA-256 ダイジェスト
│   ├── config/                       # JobSpec (pggql.tools/v1alpha1) YAML パーサー、バリデータ、planHash 計算
│   ├── source/                       # SourceReader / NodeIterator / EdgeIterator インターフェース定義
│   │   ├── factory/                  # csv, postgres, age, neo4j, cosmos を生成するコネクタファクトリ
│   │   ├── csv/                      # ローカル UTF-8 CSV ストリーミングコネクタ
│   │   ├── postgres/                 # PostgreSQL REPEATABLE READ キーセットコネクタ
│   │   ├── age/                      # Apache AGE ag_catalog & バッキングテーブル直接走査コネクタ
│   │   ├── neo4j/                    # Neo4j 5 Bolt v5 コネクタ
│   │   └── cosmos/                   # Azure Cosmos DB NoSQL (JSON Pointer) & Gremlin デュアルモードコネクタ
│   ├── ledger/                       # pgt_meta スキーマ (migration_job, batch_log, id_map) & クラッシュリカバリ管理
│   ├── target/pggql/                 # pggql native-typed-v3 Writer、事前チェック、ステージング、コンパクション、公開
│   ├── pipeline/                     # ダブルバッファ・ストリーミングバッチ構築 (StreamNodes / StreamEdges)
│   ├── verify/                       # MIG-04 3階層等価性検証エンジン & ワイヤタグ分岐スカラーアンパック
│   ├── plan/                         # source.Inspect + target.PreflightCheck による非破壊マイグレーションプランナ
│   ├── job/                          # ライフサイクルオーケストレータ (RunLoad, RunResume, Status)
│   └── report/                       # 構造化 JSON レポート出力 & 決定論的終了コード (0, 2, 3, 4, 5)
├── spec/                             # 規範仕様ドキュメント (MIG-01 .. MIG-04)
├── formal/                           # Lean 4 機械検証証明 (Migration.lean) & TLA+ リカバリ仕様 (tla/Recovery.tla)
└── infra/                            # Azure Bicep IaC (Cosmos DB + Network Security Perimeter + Entra ID RBAC)
```

### 各パッケージの責務一覧

| パッケージ | 主要な型・関数 | アーキテクチャ上の役割 |
| :--- | :--- | :--- |
| **`internal/model`** | `Key`, `Value`, `DecimalValue`, `NodeRecord`, `EdgeRecord`, `Batch`, `MultisetDigest` | メモリ上の正規化グラフ表現を定義。自己区切りバイナリキー符号化（`Key.CanonicalBytes()`）、`INT32_MIN`（`-2147483648`）の境界昇格（`WriteCanonicalDigest`）、`ParseDecimal` によるスケール保持、および順序非依存の 256ビットマルチセット累積器（`XOR` + `ADD mod 2^256`）を実装します。 |
| **`internal/config`** | `JobSpec`, `LoadSpec`, `Validate`, `PlanHash` | `job.yaml` を解析し、デフォルト値（`batchRows: 5000`、`batchBytes: 16 MiB`、`apiVersion: pggql.tools/v1alpha1`）の適用、認証情報のマスク（`sanitizedCopy`）、および決定論的 SHA-256 `planHash` の算出を行います。 |
| **`internal/source`** | `Reader` (`SourceReader`), `NodeIterator`, `EdgeIterator`, `Metadata` | データソースとストリーミングパイプライン間の共通契約を定義。`internal/source/factory` が `spec.Source.Kind` に応じて各コネクタを初期化します。 |
| **`internal/ledger`** | `Store`, `JobRecord`, `EnsureSchema`, `InitOrLoadJob`, `IncrementEpoch`, `CheckBatchInTx`, `RecordBatchInTx`, `RecordVerification` | ターゲット PostgreSQL の `pgt_meta` スキーマ（`pgt_meta.migration_job`、`pgt_meta.batch_log`、`pgt_meta.id_map`）を管理。フェンシング世代 `epoch` の更新と冪等バッチコミットを保証します。 |
| **`internal/target/pggql`** | `Writer`, `PreflightCheck`, `EnsureShadowGraph`, `CommitNodeBatch`, `CommitEdgeBatch`, `FinalizeGraph`, `PublishGraph`, `GrantReadPrivileges` | PostgreSQL 18 / 19 上の `pg_gql` とのブリッジ層。事前チェック、`COPY` による一括ステージング、`gql.pack_property_scalar` / `gql.pack_property_map` によるバイナリパック、`_ids` での連続 ID 予約、`gql.compact()` の収束実行、アトミックなスキーマ公開を担います。 |
| **`internal/pipeline`** | `StreamNodes`, `StreamEdges`, `BatchSink` | `NodeIterator` / `EdgeIterator` からレコードを読み取り、`batchRows`（`5000`）および `batchBytes`（`16 MiB`）の上限管理、バッチ SHA-256 ダイジェスト計算、および容量 `2` のダブルバッファチャネルを介した `Writer` への供給を行います。 |
| **`internal/verify`** | `Run`, `Report`, `Tier1Metrics`, `Tier2Metrics`, `Tier3Metrics` | ソースコネクタのストリームと、`native-typed-v3` ターゲットテーブルからアンパックしたデータ（`gql.unpack_property_map` ＋ワイヤタグ分岐）を照合する `MIG-04` 3階層等価性検証を実行します。 |
| **`internal/plan`** | `Build`, `PlanReport` | ターゲットの状態を変更せずに `source.Inspect(ctx)` と `writer.PreflightCheck(ctx)` を実行し、`plan.json` を生成します。 |
| **`internal/job`** | `RunLoad`, `RunResume`, `Status`, `RunOptions` | `ledger.Store`、`pipeline`、`pggql.Writer` を統合制御します。クラッシュリカバリ検証用の `--fail-after-batches` フォルトインジェクション機能も備えます。 |
| **`internal/report`** | `WriteJSON`, `CodedError`, `ExitCodeForError` | ドメインエラー（`ERR_*`）を決定論的終了コード（`0`, `2`, `3`, `4`, `5`）へマッピングし、構造化 JSON レポートを出力します。 |

---

## 2. ターゲット Writer の内部構造 (`internal/target/pggql/writer.go`)

`internal/target/pggql/writer.go` が PostgreSQL 上の `pggql`（`pg_gql`）とどのように連携しているかを理解することは、ターゲット書き込み処理の拡張やパフォーマンス最適化において重要です。

### 2.1 カタログ解決 (`gql.graphs` と物理ストレージスキーマ)

`pggql` で `SELECT gql.create_graph(<graph_name>)` を実行すると、拡張カタログ `gql.graphs`（概念設計上の `gql.graph_catalog` / `gql.label_catalog` / `gql.property_catalog` に対応）にエントリが登録され、以下の内部テーブル群を持つ物理ストレージスキーマが作成されます。

- `<storage_schema>._graph`: グラフメタデータ（`graph_name`、ストレージ形式バージョン）。
- `<storage_schema>._ids`: `'node'` および `'edge'` の次に割り当てる `graphid` を管理するシーケンステーブル（`kind TEXT PRIMARY KEY, next_id BIGINT`）。
- `<storage_schema>.nodes`: カスタム Table Access Method（`USING gql_node`）による頂点テーブル `(id graphid, labels text[], properties gql.property_map)`。
- `<storage_schema>.edges`: カスタム Table Access Method（`USING gql_edge`）によるエッジテーブル `(id graphid, src graphid, dst graphid, label text, directed boolean, properties gql.property_map)`。行挿入時に `AFTER INSERT` トリガー `gql._record_adjacency()` が発火し、`_adj_delta` に隣接差分を記録します。
- `<storage_schema>._adj_delta`: エッジ挿入時に追記される可変隣接デルタテーブル。
- `<storage_schema>._adj_base`: `SELECT gql.compact(<storage_schema>, 4096)` によって構築される圧縮隣接チャンク（`chunk-v2`）テーブル。

`ResolveStorageSchema` はスキーマ名をハードコードせず、常に `gql.graphs` から動的に解決します。

```sql
SELECT storage_schema::text
FROM gql.graphs
WHERE graph_name = $1;
```

### 2.2 ステージングテーブル、キーマップ (`pgt_meta.id_map`)、`gql.pack_property_scalar`

1行ずつの SQL 往復オーバーヘッドを排除するため、`CommitNodeBatch` と `CommitEdgeBatch` は PostgreSQL の `COPY` プロトコル（`pgx.CopyFrom`）でトランザクションスコープの一時ステージングテーブル（`ON COMMIT DROP`）へ一括転送し、永続キー全単射テーブル `pgt_meta.id_map`（ノード用の `kind = 'N'` / 概念設計上の `pgt_meta.key_map_node`、およびエッジ用の `kind = 'E'` / 概念設計上の `pgt_meta.key_map_edge` を統合）と結合してネイティブ形式へ変換します。

#### ノードバッチのコミットフロー (`CommitNodeBatch`)

単一の `pgx.Tx` トランザクション内で以下のステップを実行します。

1. **冪等性ガード**: `ledger.CheckBatchInTx` で `pgt_meta.batch_log` の `(job_id, 'NODES', batch.Seq)` を確認します。
2. **`COPY` によるステージング**:
   - `_pgt_stage_nodes (ord INT PRIMARY KEY, scope TEXT, src_key BYTEA, labels TEXT[])` および `_pgt_stage_node_props (ord INT, prop_key TEXT, val_kind SMALLINT, bool_val BOOLEAN, int_val BIGINT, float_val DOUBLE PRECISION, str_val TEXT, num_val TEXT)`（概念設計上の `pgt_meta.stg_nodes_*` に相当）を作成し、`tx.CopyFrom` で一括投入します。
3. **`_ids` での連続 `graphid` ブロック予約**:
   - `<storage_schema>._ids` の `'node'` 行を `FOR UPDATE` でロックし、`startID = next_id` を取得した上で、`next_id = startID + len(batch.Nodes)` へ1回の `UPDATE` で進めます。
   - `dst_id = ($1::bigint + s.ord)::graphid` を計算した `_pgt_alloc_nodes` を生成します。
4. **ベクトル化された属性マップのパック (`gql.pack_property_scalar` & `gql.pack_property_map`)**:
   - `val_kind`（`1=Bool`, `2=Int64`, `3=Float64`, `4=String`, `5=Decimal`）に応じて `gql.pack_property_scalar` を呼び出し、頂点単位で `gql.pack_property_map` に集約して `<storage_schema>.nodes` に一括挿入します。
     ```sql
     INSERT INTO <storage_schema>.nodes (id, labels, properties)
     SELECT
       a.dst_id,
       a.labels,
       COALESCE(p.props, gql.pack_property_map(ARRAY[]::text[], ARRAY[]::gql.property_scalar[]))
     FROM _pgt_alloc_nodes a
     LEFT JOIN (
       SELECT
         ord,
         gql.pack_property_map(
           ARRAY_AGG(prop_key ORDER BY prop_key),
           ARRAY_AGG(
             CASE val_kind
               WHEN 1 THEN gql.pack_property_scalar(bool_val)
               WHEN 2 THEN gql.pack_property_scalar(int_val)
               WHEN 3 THEN gql.pack_property_scalar(float_val)
               WHEN 4 THEN gql.pack_property_scalar(str_val)
               WHEN 5 THEN gql.pack_property_scalar(num_val::numeric)
             END
             ORDER BY prop_key
           )
         ) AS props
       FROM _pgt_stage_node_props
       GROUP BY ord
     ) p ON p.ord = a.ord
     ORDER BY a.ord;
     ```
5. **全単射マップと台帳のコミット**:
   - `(job_id, 'N', scope, src_key, dst_id::bigint, batch_seq)` を `pgt_meta.id_map` に挿入し、`ledger.RecordBatchInTx` で `pgt_meta.batch_log` と `pgt_meta.migration_job` を更新します。

#### エッジバッチのコミットフロー (`CommitEdgeBatch`)

1. **`COPY` によるステージング**:
   - `_pgt_stage_edges` および `_pgt_stage_edge_props`（概念設計上の `pgt_meta.stg_edges_*`）へ一括ロードします。
2. **未解決端点の検証 (`ERR_DANGLE_EDGE`)**:
   - ステージングされた全エッジの `(src_scope, src_key)` および `(dst_scope, dst_key)` が `pgt_meta.id_map`（`kind = 'N'`）に存在するか検証します。1件でも存在しない場合は `ERR_DANGLE_EDGE` でロールバックします。
3. **連続エッジ `graphid` の予約と挿入**:
   - `<storage_schema>._ids`（`WHERE kind = 'edge' FOR UPDATE`）で連続 ID を予約します。
   - `_pgt_alloc_edges` と `pgt_meta.id_map` を始点用（`m_src`）・終点用（`m_dst`）に2回結合して 64ビット `graphid` を解決し、`gql.pack_property_map` でパックした属性とともに `<storage_schema>.edges` に挿入します。
   - `<storage_schema>.edges` への挿入により `gql._record_adjacency()` トリガーが実行され、`<storage_schema>._adj_delta` に差分が記録されます。

### 2.3 隣接チャンク・コンパクションループ (`FinalizeGraph` & `gql.compact`)

全エッジバッチのコミット完了後（`state = 'FINALIZE_GRAPH'`）、`FinalizeGraph` は `<storage_schema>._adj_delta` の行を `4096` 件単位で `<storage_schema>._adj_base` の圧縮チャンクへ統合します。

```sql
SELECT gql.compact($1::regnamespace, 4096);
```

- `gql.compact` の戻り値が `0` になり、かつ `SELECT COUNT(*) FROM <storage_schema>._adj_delta` が `0` になるまで反復実行します。
- 収束後、`ANALYZE <storage_schema>.nodes`、`ANALYZE <storage_schema>.edges`、`ANALYZE <storage_schema>._adj_base`、`ANALYZE <storage_schema>._adj_delta` を実行し、公開直後から `pggql` のコストベースオプティマイザが正確な統計情報を利用できるようにします。

---

## 3. 新規 `source.SourceReader` コネクタの実装方法

新しいデータソース用のコネクタを追加するには、`internal/source/source.go` のインターフェースを実装し、2つのファイルに登録します。

### ステップ 1: `source.Reader`、`source.NodeIterator`、`source.EdgeIterator` の実装

`internal/source/<myconnector>/reader.go` を作成します。

```go
package myconnector

import (
	"context"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
)

type Reader struct {
	cfg     config.MyConnectorSourceConfig
	mapping config.MappingConfig
}

func New(cfg config.MyConnectorSourceConfig, mapping config.MappingConfig) (*Reader, error) {
	return &Reader{cfg: cfg, mapping: mapping}, nil
}

// 1. Inspect は `pggql-tools plan` 用の決定論的メタデータを返します。
func (r *Reader) Inspect(ctx context.Context) (source.Metadata, error) {
	return source.Metadata{
		SourceFingerprint: "myconnector:endpoint/db",
		EstimatedNodes:    1000,
		EstimatedEdges:    5000,
		SupportsResume:    true,
	}, nil
}

// 2. OpenNodes は `cursor` の直後から読み出す NodeIterator を返します。
func (r *Reader) OpenNodes(ctx context.Context, cursor string) (source.NodeIterator, error) {
	// cursor が空でない場合は JSON を解析し、最後にコミットされた位置の次から開始します。
	return &nodeIter{}, nil
}

// 3. OpenEdges は `cursor` の直後から読み出す EdgeIterator を返します。
func (r *Reader) OpenEdges(ctx context.Context, cursor string) (source.EdgeIterator, error) {
	return &edgeIter{}, nil
}

func (r *Reader) Close() error { return nil }
```

### ステップ 2: コネクタが満たすべき4つの不変条件

すべてのコネクタ実装は以下の4つの不変条件を守る必要があります。

1. **決定論的順序と厳密なカーソル再開**:
   - `Cursor()` は直前に返却したレコードの正確な位置を表す JSON 文字列を返すこと。
   - その JSON 文字列を `OpenNodes(ctx, cursor)` / `OpenEdges(ctx, cursor)` に渡した際、重複や欠落なく **次のレコード** から再開されること。
2. **正規化キー (`model.Key`) の構築**:
   - `model.NewInt64Key`、`model.NewUTF8Key`、`model.NewBytesKey`、`model.NewCompositeKey` を使用すること。
   - エッジの `SrcKey` および `DstKey` は、対応する `NodeRecord.Key` と同一の `Scope` および `KeyType` を使用すること。
3. **ラベル正規化 (`model.NormalizeNodeLabels`)**:
   - 頂点ラベルは必ず `model.NormalizeNodeLabels(rawLabels, r.mapping.DeduplicateLabels)` を通し、辞書順ソートと個数制限（1〜16個）を保証すること。
4. **正規化属性値 (`model.Value`)**:
   - `model.BoolValue`、`model.Int64Value`、`model.Float64Value`（`NaN`/`±Inf` 拒否）、`model.StringValue`（UTF-8 検証）、`model.DecimalValueFromString`（末尾ゼロのスケール保持）を使用すること。

### ステップ 3: `internal/config/config.go` と `internal/source/factory/factory.go` への登録

1. `internal/config/config.go` に `KindMyConnector = "myconnector"` および設定構造体を追加し、`JobSpec.Validate()` にバリデーションを記述します。
2. `internal/source/factory/factory.go` の `Open` 関数内の `switch spec.Source.Kind` に新しい `case` を追加します。

---

## 4. ローカル E2E テスト (Apple Container `container` & Docker)

`pggql-tools` は、macOS（Apple Silicon）の **Apple Container（`container`）** または **Docker（`docker`）** を使用して、ローカル環境で移行・クラッシュリカバリ・3階層等価性検証のフル E2E テストを実行できます。

### ローカル E2E テストで使用するコンテナイメージ

| 役割 | コンテナイメージ | 標準ポート | 備考 |
| :--- | :--- | :---: | :--- |
| **ターゲット PostgreSQL 18 + `pg_gql`** | `rioriost/pggql:pg18` | `55432` | 標準ターゲット DB（`wal_level=replica`、`pg_gql` 導入済み）。 |
| **ターゲット PostgreSQL 19 + `pg_gql`** | `rioriost/pggql:pg19` | `55433` | PostgreSQL 19 互換性検証用ターゲット。 |
| **ソース Apache AGE + PostgreSQL リレーショナル** | `apache/age:latest` | `55434` | `kind: age`（`ag_catalog`）および `kind: postgres` リレーショナル抽出テストで使用。 |
| **ソース Neo4j 5** | `neo4j:5-community` | `57687` (Bolt) | `kind: neo4j` Bolt v5 抽出テストで使用。 |

### ユニットテストおよび形式検証の実行

```bash
# Go 全ユニットテスト、ビルド検証、および Lean 4 形式証明の一括実行
make check

# Go ユニットテストのみ実行
make test

# Lean 4 形式証明の検証のみ実行 (formal/Migration.lean)
make formal
```

### Apple Container (`container`) または Docker によるローカルコンテナ起動

macOS 上で **Apple Container（`container`）** を使用する場合:

```bash
# 1. ターゲット pggql (PostgreSQL 18) の起動
container run -d --name pgt-target-pg18 \
  -e POSTGRES_PASSWORD=postgres \
  -p 55432:5432 \
  rioriost/pggql:pg18 \
  postgres -c wal_level=replica -c max_wal_size=4GB

# 2. ターゲット pggql (PostgreSQL 19) の起動
container run -d --name pgt-target-pg19 \
  -e POSTGRES_PASSWORD=postgres \
  -p 55433:5432 \
  rioriost/pggql:pg19 \
  postgres -c wal_level=replica -c max_wal_size=4GB

# 3. ソース Apache AGE コンテナの起動
container run -d --name pgt-source-age \
  -e POSTGRES_PASSWORD=postgres \
  -p 55434:5432 \
  apache/age:latest

# 4. ソース Neo4j 5 Community コンテナの起動
container run -d --name pgt-source-neo4j \
  -e NEO4J_AUTH=neo4j/testpassword \
  -p 57687:7687 -p 57474:7474 \
  neo4j:5-community
```

*(Docker を使用する場合は `container run` を `docker run` に置き換えてください。)*

### クラッシュリカバリと等価性検証の E2E 実行手順

```bash
# バイナリのビルド
make build

# 1. 移行計画の作成
./bin/pggql-tools plan --spec job.yaml --out plan.json

# 2. 2バッチ完了後に意図的なクラッシュを発生させる (--fail-after-batches 2 は終了コード 3 を返す)
./bin/pggql-tools load --spec job.yaml --job e2e-test-01 --fail-after-batches 2 || echo "Expected exit code: $?"

# 3. pgt_meta.migration_job に保存されたカーソルとステートを確認
./bin/pggql-tools status --target-dsn "postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable" --job e2e-test-01

# 4. 永続化カーソルから残りのバッチを再開して完了させる
./bin/pggql-tools resume --spec job.yaml --job e2e-test-01

# 5. Tier 3 等価性検証の実行
./bin/pggql-tools verify --spec job.yaml --job e2e-test-01 --tier 3 --out verify.json

# 6. シャドウグラフを本番 targetGraph へアトミックに公開
./bin/pggql-tools publish --target-dsn "postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable" --job e2e-test-01
```

---

## 5. Azure Cosmos DB クラウド E2E テスト (`infra/main.bicep`)

`kind: cosmos`（モード A: `nosql` JSON Pointer モード、およびモード B: `gremlin` ドキュメントモード）を実クラウド環境で検証するため、`infra/` 配下にサブスクリプションスコープの Bicep テンプレートを用意しています。

### インフラストラクチャ構成 (`infra/`)

```text
infra/
├── main.bicep                        # サブスクリプションスコープのデプロイオーケストレータ
└── modules/
    ├── cosmos.bicep                  # サーバーレス Cosmos DB アカウント (disableLocalAuth: true)
    ├── cosmos-data.bicep             # データベース + 3コンテナ (vertices, edges, gremlin) + Entra ID RBAC
    └── network-perimeter.bicep       # Network Security Perimeter (NSP) + 開発者 IP 受信ルール
```

`infra/main.bicep` の主なセキュリティ・設計特性は以下の通りです。

1. **サーバーレス Cosmos DB アカウント (`infra/modules/cosmos.bicep`)**:
   - `EnableServerless` 機能を有効化してプロビジョニングし、アイドル時のコストを最小化します。
   - **`disableLocalAuth: true`**（マスターキー／SAS 認証の完全無効化）および `minimalTlsVersion: 'Tls12'` を強制します。
2. **データプレーンコンテナと Microsoft Entra ID RBAC (`infra/modules/cosmos-data.bicep`)**:
   - データベース `pggqltools` と、`/partitionKey` でパーティション分割された3つのコンテナ（`vertices`、`edges`、`gremlin`）を作成します。
   - `developerPrincipalId` に対して **Cosmos DB Built-in Data Contributor** ロール（`00000000-0000-0000-0000-000000000002`、Data Reader `00000000-0000-0000-0000-000000000001` の全権限を包含）を割り当てます。
3. **Network Security Perimeter (`infra/modules/network-perimeter.bicep`)**:
   - Cosmos DB アカウントを `Microsoft.Network/networkSecurityPerimeters`（Learning / Enforced モード対応）に関連付け、開発者のパブリック IPv4（`developerIp/32`）からのアクセスのみを許可します。

### デプロイとライブ Cosmos DB E2E テストの実行手順

```bash
# 1. サインイン中の Entra ID オブジェクト ID と現在のグローバル IPv4 アドレスを取得
PRINCIPAL_ID=$(az ad signed-in-user show --query id -o tsv)
MY_IP=$(curl -s https://ifconfig.me)

# 2. サブスクリプションスコープで Bicep テンプレートをデプロイ
az deployment sub create \
  --location japaneast \
  --template-file infra/main.bicep \
  --parameters \
    environmentName=dev01 \
    location=japaneast \
    developerPrincipalId="$PRINCIPAL_ID" \
    developerIp="$MY_IP"

# 3. デプロイ出力から Cosmos DB エンドポイントを環境変数に設定
export PGGQL_COSMOS_TEST_ENDPOINT=$(az deployment sub show \
  --name main \
  --query properties.outputs.PGGQL_COSMOS_TEST_ENDPOINT.value -o tsv)
export PGGQL_COSMOS_TEST_DATABASE="pggqltools"

# 4. ライブシード投入および NoSQL / Gremlin 両モードの抽出テストを実行
go test -v ./internal/source/cosmos -run TestSeedAndReadAzureCosmosDB
```

---

## 6. リリース＆マルチプラットフォーム・パッケージング

`pggql-tools` は CGO に依存しない単一静的バイナリ（`CGO_ENABLED=0`）としてビルドされ、以下の5つの配布チャネルで提供されます。

| 配布チャネル | アーティファクト／座標 | 対応プラットフォーム |
| :--- | :--- | :--- |
| **1. Docker Hub** | `rioriost/pggql-tools:<tag>` & `rioriost/pggql-tools:latest` | `linux/amd64`, `linux/arm64`（マルチアーキテクチャ OCI イメージ） |
| **2. GitHub Container Registry (GHCR)** | `ghcr.io/rioriost/pggql-tools:<tag>` | `linux/amd64`, `linux/arm64` |
| **3. Homebrew Tap** | `brew install rioriost/tap/pggql-tools` | `darwin/arm64`, `darwin/amd64`, `linux/amd64`, `linux/arm64` |
| **4. Debian / Ubuntu パッケージ (`.deb`)** | `pggql-tools_<version>_linux_amd64.deb` / `arm64.deb` | Debian 12+, Ubuntu 22.04 / 24.04（GoReleaser + `nfpm`） |
| **5. スタンドアロンアーカイブ (`.tar.gz` / `.zip`)** | GitHub Releases + `checksums.txt` (SHA-256) | `linux/{amd64,arm64}`, `darwin/{amd64,arm64}` |

### `pggql` 新規リリース連動の自動ビルド・テスト・リリースパイプライン (`.github/workflows/pggql-sync.yml`)

アップストリームの [`rioriost/pggql`](https://github.com/rioriost/pggql) で新しいリリースが公開されると、`pggql-tools` は自動的にビルド・PostgreSQL 18 / 19 での E2E 互換性テスト・リリース公開を実行します。

1. **最新リリース検知 (`tools/resolve-pggql-release.py`)**:
   - 6時間ごとの定期スケジュール（`0 */6 * * *`）、`repository_dispatch`（`types: [pggql-release]`）、または `workflow_dispatch` で起動します。
   - `rioriost/pggql` の最新リリース／タグを取得し、`rioriost/pggql-tools` の GitHub Releases および Docker Hub（`rioriost/pggql-tools`）の公開状態と比較して未リリースバージョンを判定します。
2. **PostgreSQL 18 / 19 ライブ E2E 互換性検証 (`tools/test-pggql-compat.sh`)**:
   - **PostgreSQL 18** および **PostgreSQL 19** の `rioriost/pggql` コンテナを起動（Docker Hub に未反映の場合は `rioriost/pggql` の該当タグから直接ビルド）します。
   - `pggql-tools inspect`、`migrate --mode fresh`、`migrate --mode resume`、`verify --level structural --level statistical`、`gql.execute` による GQL クエリ検証、および `clean` を一気通貫で検証します。
3. **自動リリース＆マルチアーキテクチャ配信 (`.github/workflows/release.yml` & `docker-publish.yml`)**:
   - 新しい `pggql` バージョンが検知され、PG 18 / 19 の全 E2E テストを通過すると、自動的に `v<version>` タグを作成し、GitHub Release（6環境向けアーカイブ、`.deb` パッケージ、`SHA256SUMS`）と Docker Hub（`rioriost/pggql-tools`）・GHCR（`ghcr.io/rioriost/pggql-tools`）のマルチアーキテクチャイメージを公開します。

### リリース前チェックリスト

リリースタグ（`vX.Y.Z`）を作成する前に、以下の全項目を確認します。

1. **ユニット＆統合テストスイート**: `make test` がデータ競合なしで全件パスすること。
2. **形式検証スイート**: `make formal`（`lean formal/Migration.lean`）が警告ゼロ・`sorry` ゼロで成功すること。
3. **バージョン埋め込み確認**: `-ldflags "-s -w -X main.version=vX.Y.Z"` でビルドし、`./bin/pggql-tools version` の出力を確認。
4. **マルチアーキテクチャコンテナ＆GoReleaser 配布**:
   - GoReleaser により `linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64` 向けバイナリのクロスコンパイル、`.deb` パッケージの生成、Homebrew Formula の更新、および `rioriost/pggql-tools`（Docker Hub）と `ghcr.io/rioriost/pggql-tools` へのマルチアーキテクチャマニフェストのプッシュを実行します。
