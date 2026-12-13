# pggql-tools ユーザー＆運用マニュアル

[English](user_guide_en.md) | **日本語** | [README](../README.ja.md)

本マニュアルでは、PostgreSQL 18 / 19 上の **pggql**（`CREATE EXTENSION pg_gql`）向けに設計された決定論的・クラッシュ再開可能・形式検証済みグラフ移行＆検証ツールキット **pggql-tools**（`pggql-tools`）のエンドツーエンド運用ライフサイクルを解説します。

---

## 目次

1. [6段階の移行ライフサイクル概要](#1-6段階の移行ライフサイクル概要)
2. [CLI リファレンスと決定論的終了コード](#2-cli-リファレンスと決定論的終了コード)
3. [`job.yaml` 設定スキーマ完全リファレンス](#3-jobyaml-設定スキーマ完全リファレンス)
4. [`plan.json` の詳細とターゲット事前チェック（Preflight Checks）](#4-planjson-の詳細とターゲット事前チェックpreflight-checks)
5. [シャドウグラフ分離とゼロダウンタイム・アトミック公開](#5-シャドウグラフ分離とゼロダウンタイムアトミック公開)
6. [レジューム（再開）・クラッシュリカバリと台帳ステートマシン](#6-レジューム再開クラッシュリカバリと台帳ステートマシン)
7. [3階層（Tier 1〜3）等価性検証（`verify`）](#7-3階層tier-13等価性検証verify)
8. [トラブルシューティング＆パフォーマンスチューニングガイド](#8-トラブルシューティングパフォーマンスチューニングガイド)

---

## 1. 6段階の移行ライフサイクル概要

`pggql-tools` は、移行計画の策定、バルクロード、障害からの再開、数学的等価性検証、および本番環境への切り替えを **6つの明示的かつ監査可能なライフサイクルステージ** に分離しています。

```text
[1. plan] ──► [2. load] ──► [3. status] ──► [4. resume] ──► [5. verify] ──► [6. publish]
     │             │             │               ▲               │               │
     ▼             ▼             └───────────────┘               ▼               ▼
 plan.json    シャドウグラフ  pgt_meta.migration_job       verify_report.json  アトミック切替
              + id_map       + pgt_meta.batch_log         (Tier 1 / 2 / 3)    + 読取RBAC付与
```

| ステージ | サブコマンド | 台帳ステート遷移 | 運用上の役割 |
| :--- | :--- | :--- | :--- |
| **1. Plan（計画）** | `pggql-tools plan` | *(読み取り専用の事前検査)* | `job.yaml` を検証し、ソースコネクタのメタデータ検査（`Inspect`）とターゲット PostgreSQL の非破壊事前チェック（`PreflightCheck`）を実行。正規化された SHA-256 `planHash` を算出して `plan.json` を出力します。 |
| **2. Load（ロード）** | `pggql-tools load` | `PLANNED` → `PREFLIGHTED` → `STAGE_NODES` → `FINALIZE_NODES` → `STAGE_EDGES` → `FINALIZE_GRAPH` | `pgt_meta` 台帳テーブル群を初期化し、分離されたシャドウグラフ（`<graph>__mig_<job_id>`）を作成。`COPY` により一時ステージングテーブルへノード・エッジバッチを流し込み、`gql.pack_property_map` による属性パック、`_ids` での連続 `graphid` 予約、および `gql.compact(<storage_schema>, 4096)` による `_adj_delta` のコンパクションを実行します。 |
| **3. Status（状態確認）** | `pggql-tools status` | *(読み取り専用の状態照会)* | `pgt_meta.migration_job` および `pgt_meta.batch_log` を読み取り、現在のステート、`epoch`、コミット済みノード／エッジバッチ番号、永続化されたソースカーソル、検証ステータス、エラー診断情報を JSON 形式で出力します。 |
| **4. Resume（再開）** | `pggql-tools resume` | `epoch` をインクリメントし、`STAGE_NODES` / `STAGE_EDGES` / `FINALIZE_GRAPH` から再開 | プロセスクラッシュ、ネットワーク切断、または `--fail-after-batches` による中断から復旧します。フェンシング世代 `epoch` を進め、`job.yaml` と `plan_hash` の一致を検証した上で、`payload_sha256` による冪等バッチ再生保護を伴って `last_node_cursor` / `last_edge_cursor` から処理を再開します。 |
| **5. Verify（検証）** | `pggql-tools verify` | `FINALIZE_GRAPH` → `VERIFIED` | ソースコネクタのストリームと、`pggql` `native-typed-v3` ターゲットテーブルからアンパックしたデータを比較する3階層等価性検証（`MIG-04`）を実行し、現在の `epoch` に対する検証結果を記録します。 |
| **6. Publish（公開）** | `pggql-tools publish` | `VERIFIED` → `PUBLISHED` | `verified_epoch == epoch`、`verification_status == 'PASS'`、および `_adj_delta` が空（`0` 行）であることを確認した上で、単一 DDL トランザクション内でシャドウグラフを本番 `target_graph` へアトミックに昇格させ、必要に応じて読み取りロール権限を付与します（`--grant-read-role <role>`）。 |

---

## 2. CLI リファレンスと決定論的終了コード

### サブコマンド一覧

```bash
# 1. 決定論的な移行計画と事前チェックレポートの生成
pggql-tools plan --spec job.yaml --out plan.json

# 2. シャドウグラフへのバルクロード実行
pggql-tools load --spec job.yaml --job <job_id> [--fail-after-batches N]

# 3. pgt_meta.migration_job から実行中またはクラッシュ後の進捗を確認
pggql-tools status --target-dsn "$PG_DSN" --job <job_id>

# 4. 中断・クラッシュしたジョブを最後の永続化カーソルから再開
pggql-tools resume --spec job.yaml --job <job_id> [--fail-after-batches N]

# 5. Tier 1 / Tier 2 / Tier 3 の等価性検証を実行
pggql-tools verify --spec job.yaml --job <job_id> --tier 3 --sample-paths 100 --out verify.json

# 6. 検証済みシャドウグラフのアトミック公開と読み取り権限の付与
pggql-tools publish --target-dsn "$PG_DSN" --job <job_id> [--grant-read-role gql_reader]

# ビルドバージョンの表示
pggql-tools version
```

### 決定論的終了コード（Exit Codes）

`pggql-tools` は、CI/CD パイプラインや Kubernetes Job が「設定エラー」「再開可能な一時停止」「検証不一致」を確実に判別できるよう、厳密な終了コード（`internal/report/report.go`）を返します。

| 終了コード | 定数名 | 意味 | 主な原因と対処方法 |
| :---: | :--- | :--- | :--- |
| **`0`** | `ExitOK` | 正常終了 | コマンドが正常に完了（`plan`、`load`、`status`、`resume`、`PASS` 判定の `verify`、`publish`）。 |
| **`2`** | `ExitInvalidInput` | 入力不正／事前チェック失敗 | CLI フラグ不足、`job.yaml` の構文・スキーマ不正、`resume` 時の `plan_hash` 不一致、`pg_gql` 拡張未導入、`wal_level = logical`、未サポート属性値（`NaN`、`±Infinity`、ネストされたマップ、17個以上のラベル）。設定またはターゲット PostgreSQL の設定を修正してください。 |
| **`3`** | `ExitResumableStop` | 再開可能な中断 | ソース／ターゲットの一時的な通信切断、`SIGINT`/`SIGTERM`、または `--fail-after-batches` による意図的な停止。`pggql-tools resume` で安全に再開可能です。 |
| **`4`** | `ExitVerifyFailed` | 等価性検証の不一致 | `pggql-tools verify` が Tier 1（件数・次数分布）、Tier 2（SHA-256 マルチセットダイジェスト）、または Tier 3（境界値・自己ループ・多重辺）の不一致を検出。**公開（`publish`）せず**、`verify.json` を確認してください。 |
| **`5`** | `ExitVerifyIncomplete` | 検証・公開の前提条件未達 | `<storage_schema>._adj_delta` に未コンパクションの行が残っているか、現在の `epoch` で `pggql-tools verify` が `PASS` する前に `pggql-tools publish` が実行されました。 |

---

## 3. `job.yaml` 設定スキーマ完全リファレンス

`pggql-tools` は宣言的な YAML ジョブ定義（`apiVersion: pggql.tools/v1alpha1`、`pggql-tools/v1alpha1` 表記にも対応）を使用します。以下にトップレベルセクションとランタイム構造体（`internal/config/config.go`）の完全な対応を示します。

### 標準的な `job.yaml` の構造

```yaml
apiVersion: pggql.tools/v1alpha1

# ジョブ識別子は CLI の --job <job_id> で指定
# （"job-prod-01" のような任意文字列は決定論的な UUID v5 に正規化され、
#   RFC 4122 UUID 文字列はそのまま使用されます）

source:
  kind: postgres            # csv | postgres | age | neo4j | cosmos のいずれか
  postgres:                 # source.kind に対応するコネクタ固有設定ブロック
    dsn: "postgres://reader@src-pg:5432/erp?sslmode=require"
    nodes:
      - scope: "customers"
        table: "public.customers"
        keyColumns: ["customer_id"]
        labels: ["Customer", "Account"]
        properties:
          name: "full_name"
          tier: "loyalty_tier"
          balance: "credit_balance"
          active: "is_active"
    edges:
      - scope: "orders"
        table: "public.orders"
        keyColumns: ["order_id"]
        label: "PLACED_BY"
        srcScope: "customers"
        srcColumns: ["customer_id"]
        dstScope: "customers"
        dstColumns: ["referrer_id"]
        directed: true
        properties:
          amount: "total_amount"
          created_at: "order_date"

target:
  dsn: "postgres://postgres@dst-pg18:5432/graphdb?sslmode=disable"
  targetGraph: "commerce"                # 本番公開グラフ名
  shadowGraph: "commerce__mig_202604"    # 分離されたシャドウグラフ名（省略時は <targetGraph>__mig_<job_id>）
  grantReadRole: "analytics_reader"      # publish 時に USAGE + SELECT 権限を付与する PostgreSQL ロール（任意）

mapping:
  deduplicateLabels: true                # ノードラベルの重複排除と辞書順ソートを有効化
  rejectNulls: false                     # false の場合、SQL/JSON の NULL 属性は省略（スパース属性セマンティクス）
  jsonPolicy: "stringify"                # error | stringify（ネストされたオブジェクト／配列を正規化 JSON 文字列へ変換）

limits:
  batchRows: 5000                        # 1トランザクションバッチあたりの最大レコード数（デフォルト: 5000）
  batchBytes: 16777216                   # 1バッチあたりの最大ペイロードバイト数（デフォルト: 16 MiB）
```

### 概念スキーマおよびランタイムフィールド一覧

運用ランブック上の概念キー（`job_id`、`mappings.nodes`、`mappings.edges`、`execution.batch_size`、`execution.workers`、`verification`）と `internal/config/config.go` の実装フィールドの対応は以下の通りです。

| 概念キー | `job.yaml` 実装パス (`internal/config`) | 型 | デフォルト値 | 説明 |
| :--- | :--- | :--- | :--- | :--- |
| `apiVersion` | `apiVersion` | `string` | `pggql.tools/v1alpha1` | スキーマバージョン識別子（`pggql.tools/v1alpha1` または `pggql-tools/v1alpha1`）。 |
| `job_id` | CLI `--job <job_id>` | `string` / `UUID` | *(`load`/`resume`/`verify`/`publish` で必須)* | 移行ジョブの一意識別子。非 UUID 文字列は `uuid.NewSHA1(uuid.NameSpaceOID, ...)` により決定論的 UUID に変換され、`pgt_meta.migration_job.job_id` に格納されます。 |
| `source.kind` | `source.kind` | `string` | *(必須)* | ソースコネクタ種別: `csv`、`postgres`、`age`、`neo4j`、`cosmos`。 |
| `mappings.nodes` | `source.<kind>.nodes` | `[]NodeMapping` | *(コネクタ依存)* | ノード抽出ルール: `scope`、主キー列／JSON Pointer、静的・動的 `labels`（1ノードあたり 1〜16 個）、属性マッピング。 |
| `mappings.edges` | `source.<kind>.edges` | `[]EdgeMapping` | *(コネクタ依存)* | エッジ抽出ルール: `scope`、主キー列／JSON Pointer、単一エッジ `label`、`srcScope`/`srcColumns`、`dstScope`/`dstColumns`、`directed`（`true`/`false`）、属性マッピング。 |
| `target.dsn` | `target.dsn` | `string` | *(必須)* | `pg_gql` がインストールされたターゲット PostgreSQL 18 / 19 の接続文字列。 |
| `target.target_graph` | `target.targetGraph` | `string` | *(必須)* | `gql.graphs` に公開される最終的な本番グラフ名。 |
| `target.shadow_graph` | `target.shadowGraph` | `string` | `<targetGraph>__mig_<job_id>` | `STAGE_NODES` および `STAGE_EDGES` で書き込み先となる分離シャドウグラフ名。明示指定する場合は `targetGraph` と異なる名前にする必要があります。 |
| `target.grant_read_role` | `target.grantReadRole` / `--grant-read-role` | `string` | `""` | `publish` 完了時にストレージスキーマの `USAGE` とグラフテーブル群の `SELECT` を付与する PostgreSQL ロール。 |
| `mapping.deduplicate_labels` | `mapping.deduplicateLabels` | `bool` | `false` | `true` の場合、頂点ラベルの重複を排除して辞書順ソートします。`false` の場合、重複ラベルは `ERR_LABEL_BOUNDS` エラーとなります。 |
| `mapping.reject_nulls` | `mapping.rejectNulls` | `bool` | `false` | `false` の場合、`NULL` 属性値は `gql.pack_property_map` から省略されます（`MIG-01`）。 |
| `mapping.json_policy` | `mapping.jsonPolicy` | `string` | `"error"` | `"error"` はネストされた JSON オブジェクト／配列を拒否し、`"stringify"` は正規化された UTF-8 JSON 文字列（`GQL_PROPERTY_STRING`）としてシリアライズします。 |
| `execution.batch_size` | `limits.batchRows` | `int` | `5000` | 単一 PostgreSQL トランザクションおよび `COPY` ステージングサイクルでコミットする最大ノード／エッジ数。 |
| `execution.batch_bytes` | `limits.batchBytes` | `int64` | `16777216` (`16 MiB`) | バッチあたりの推定バイト上限（`EstimateRecordBytes`）。`batchRows` または `batchBytes` のいずれかに達した時点でバッチがフラッシュされます。 |
| `execution.workers` | ダブルバッファ・ストリーミングパイプライン (`internal/pipeline`) | `int` | `1` writer / streaming reader | ソースページの非同期プリフェッチとターゲット PostgreSQL への `COPY` + `pack_property_map` トランザクション書き込みをオーバーラップ実行しつつ、決定論的なバッチ順序（`Seq = 1, 2, ...`）を保証します。 |
| `verification` | CLI `--tier {1\|2\|3}` `--sample-paths N` | `int` | `--tier 3`, `--sample-paths 100` | 等価性検証の深さを制御（`Tier 1`: 件数と次数分布、`Tier 2`: 全件 SHA-256 マルチセットダイジェスト、`Tier 3`: 境界値センチネル・自己ループ・多重辺）。 |

> 各ソースコネクタ（`csv`、`postgres`、`age`、`neo4j`、`cosmos`）の固有設定については、**[ソースコネクタ・リファレンス](connectors_ja.md)** を参照してください。

---

## 4. `plan.json` の詳細とターゲット事前チェック（Preflight Checks）

`pggql-tools plan --spec job.yaml --out plan.json` を実行すると、グラフデータを一切変更することなく、ソースデータセットとターゲット PostgreSQL インスタンスの双方を検証します。

### `plan.json` の出力例

```json
{
  "apiVersion": "pggql.tools/v1alpha1",
  "planHash": "8f4b2e9c7a1d6034e5b8c2a190f3d7e6c4b2a8f109e3d5c7b9a1f2e4d6c8b0a2",
  "numericRuleVersion": "rc3-numeric-v1",
  "createdAt": "2026-04-15T09:30:00Z",
  "sourceKind": "postgres",
  "sourceFingerprint": "postgres:table:public.customers#nodes=125000;edges=480000",
  "estimatedNodes": 125000,
  "estimatedEdges": 480000,
  "supportsResume": true,
  "targetGraph": "commerce",
  "shadowGraph": "commerce__mig_202604",
  "batchRows": 5000,
  "batchBytes": 16777216,
  "targetPreflight": {
    "serverVersionNum": 180000,
    "serverEncoding": "UTF8",
    "walLevel": "replica",
    "extensionVersion": "0.3.0",
    "storageFormat": "native-typed-v3",
    "hasPackBigint": true,
    "hasPackNumeric": true
  }
}
```

### `plan.json` の各フィールド解説

- **`planHash`**: 正規化された `JobSpec`（パスワードや認証情報を除く）の SHA-256 ダイジェストです。`pgt_meta.migration_job.plan_hash` に保存され、`resume` や `verify` のたびに照合されるため、マッピングやバッチサイズを途中で変更した状態で誤って再開されることを防ぎます。
- **`numericRuleVersion`**: 常に `"rc3-numeric-v1"` が記録され、`MIG-01` の数値境界・精度保持規約（`INT32_MIN = -2147483648` の `GQL_PROPERTY_EXACT` `0x15` への昇格、および `DECIMAL` の末尾ゼロスケール保持）を固定します。
- **`sourceFingerprint`**: `source.Inspect(ctx)` が返すソースデータベース／コンテナ／ファイル群の決定論的フィンガープリントです。
- **`estimatedNodes` / `estimatedEdges`**: 移行前に推定されたノード数およびエッジ数です。
- **`supportsResume`**: ソースコネクタが決定論的カーソルによるレジュームをサポートしているかを示します（標準の5コネクタすべてで `true`）。

### ターゲット事前チェック（`PreflightCheck`）

`plan`、`load`、および `resume` の開始時に、`internal/target/pggql/writer.go` はターゲット PostgreSQL に対して以下の **6項目の必須事前チェック** を実行します。

| # | チェック項目 | `pggql-tools` が実行する SQL プローブ | 要件とエラーコード |
| :---: | :--- | :--- | :--- |
| **1** | **PostgreSQL バージョン** | `SELECT current_setting('server_version_num')::int` | `>= 180000`（PostgreSQL 18 または 19）であること。 |
| **2** | **UTF-8 サーバーエンコーディング** | `SELECT current_setting('server_encoding')` | `'UTF8'` であること（`ERR_PREFLIGHT_ENCODING`）。バイト単位で決定論的な UTF-8 キーおよび属性ハッシュ計算に必須です。 |
| **3** | **WAL レベル互換性** | `SELECT current_setting('wal_level')` | `'logical'` **ではない**こと（`ERR_PREFLIGHT_WAL_LEVEL_LOGICAL`）。`pggql` のカスタム Table Access Method（`gql_node` / `gql_edge`）は `wal_level = replica` または `minimal` を前提とします。 |
| **4** | **`pg_gql` 拡張の存在確認** | `SELECT extversion FROM pg_extension WHERE extname = 'pg_gql'` | `pg_gql` 拡張がインストールされていること（`ERR_PREFLIGHT_EXTENSION`）。 |
| **5** | **`native-typed-v3` ストレージ形式確認** | `SELECT gql._check_graph(...)` / `SELECT gql._graph_storage_version(...)` | グラフストレージエンジンが `native-typed-v3`（`native_typed_v3`）形式であることを確認します。 |
| **6** | **`int8`・`numeric` パック機能検出とラウンドトリップ検証** | `pg_proc` で `gql.pack_property_scalar(bigint)` と `gql.pack_property_scalar(numeric)` の有無（`hasPackBigint`, `hasPackNumeric`）を確認し、さらに `-2147483648::bigint`（`INT32_MIN`）、`5000000000::bigint`、`12345678901234567890.1250::numeric`（`scale(...) = 4`）の実データでラウンドトリップ検証を実行。 | 値と小数点以下桁数（scale）が完全に一致すること（`ERR_PREFLIGHT_NUMERIC_ROUNDTRIP`）。 |

---

## 5. シャドウグラフ分離とゼロダウンタイム・アトミック公開

### シャドウグラフ分離（`<graph>__mig_<job_id>`）

稼働中の本番グラフに直接数百万件の頂点や辺を書き込むと、ロード途中の部分グラフや未コンパクションの `_adj_delta` 行、端点が未解決のエッジが並行実行中の `gql.query(...)` クエリから見えてしまう問題が生じます。

`pggql-tools` は **シャドウグラフ分離（Shadow Graph Isolation）** によって移行途中のデータ露出を完全に防ぎます。

1. **シャドウグラフのプロビジョニング**: `job.yaml` で `target.shadowGraph` が省略された場合、`pggql-tools` は自動的に `<targetGraph>__mig_<short_job_id>` という名前のシャドウグラフを生成します（明示指定された場合は `target.shadowGraph` を使用）。
2. **物理スキーマの動的解決**: `EnsureShadowGraph` は `SELECT gql.create_graph(<shadow_graph>)` を呼び出し、`gql.graphs` カタログ（`SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`）から物理スキーマ名を動的に解決します（`gql_<name>` をハードコードしません）。
3. **分離環境でのバルクロードとコンパクション**: ノードバッチ、エッジバッチ、`_ids` シーケンス予約、および `SELECT gql.compact(storage_schema, 4096)` はすべてシャドウグラフの物理スキーマ内でのみ実行され、既存の本番グラフへのクエリには一切影響を与えません。

### ゼロダウンタイム・アトミック公開（`pggql-tools publish`）

`pggql-tools verify` が成功（`state = 'VERIFIED'`、`verification_status = 'PASS'`、`verified_epoch = epoch`）した後、`pggql-tools publish` を実行すると **単一のトランザクション内** で `PublishGraph` が実行されます。

```bash
pggql-tools publish \
  --target-dsn "postgres://postgres@localhost:5432/graphdb?sslmode=disable" \
  --job "job-prod-01" \
  --grant-read-role "gql_reader"
```

公開トランザクション（`internal/target/pggql/writer.go`）の内部動作は以下の通りです。

1. **公開前ゲートチェック**: `<shadow_storage_schema>._adj_delta` の行数が `0` であること（`ERR_UNCOMPACTED_DELTA`）、および `pgt_meta.migration_job` で現在の `epoch` に対して `verification_status = 'PASS'` が記録されていること（`ERR_PUBLISH_NOT_VERIFIED`）を確認します。
2. **アトミックなカタログ＆スキーマ切り替え**:
   - 既存の `target_graph` が `gql.graphs` に存在する場合は、同一トランザクション内で `SELECT gql.drop_graph(target_graph, true)` により削除します。
   - シャドウグラフの物理 `storage_schema` が標準の `gql_<shadow_graph>` 命名に従っている場合、`ALTER SCHEMA <shadow_schema> RENAME TO gql_<target_graph>` でスキーマをインプレースでリネームし、`<new_schema>._graph` の `graph_name` を更新します。
   - `gql.graphs` カタログをアトミックに更新します（`UPDATE gql.graphs SET graph_name = $1, storage_schema = $2::regnamespace WHERE graph_name = $3`）。
3. **最小権限の読み取りロール付与（`--grant-read-role`）**:
   - `--grant-read-role <role>`（または `job.yaml` の `target.grantReadRole`）が指定されている場合、同一トランザクション内で `GrantReadPrivileges` が実行され、公開後の物理スキーマおよび `native-typed-v3` 内部テーブル群への読み取り権限が付与されます。
     ```sql
     GRANT USAGE ON SCHEMA <storage_schema> TO <role>;
     GRANT SELECT ON TABLE
       <storage_schema>._graph,
       <storage_schema>.nodes,
       <storage_schema>.edges,
       <storage_schema>._adj_base,
       <storage_schema>._adj_delta
     TO <role>;
     ```
4. **台帳の完了記録**: `pgt_meta.migration_job.state = 'PUBLISHED'` に更新します。PostgreSQL の DDL（`ALTER SCHEMA`、`GRANT`、カタログ更新）はトランザクション制御されるため、並行する読み取りクエリは「旧グラフ」または「検証・コンパクション完了済みの新グラフ」のいずれかのみを参照し、ダウンタイムは発生しません。

---

## 6. レジューム（再開）・クラッシュリカバリと台帳ステートマシン

すべての移行状態はターゲット PostgreSQL 内の専用スキーマ `pgt_meta`（`internal/ledger/ledger.go`）に永続化されるため、外部のステートファイルや調整サーバーは不要です。

### `pgt_meta` 台帳スキーマ構成

| テーブル名 | 主キー | 主要カラムと役割 |
| :--- | :--- | :--- |
| **`pgt_meta.migration_job`** | `job_id UUID` | `plan_hash`、`numeric_rule_version`、`source_kind`、`source_fingerprint`、`target_graph`、`shadow_graph`、`storage_schema`、`state`、フェンシング世代 `epoch`、`last_node_batch`、`last_node_cursor`、`last_edge_batch`、`last_edge_cursor`、`verified_epoch`、`verification_status`、`verification_report`（`JSONB`）、`error_message` を保持。 |
| **`pgt_meta.batch_log`** | `(job_id, phase, batch_seq)` | コミット済みの各ノードバッチ（`phase = 'NODES'`）およびエッジバッチ（`phase = 'EDGES'`）の `row_count`、`byte_count`、32バイト `payload_sha256`（`BYTEA`）、および永続化ソースカーソル `cursor_token`（`JSONB`）を記録。 |
| **`pgt_meta.id_map`** | `(job_id, kind, scope, src_key)` | 正規化されたソースキー（`src_key BYTEA`）と、採番された 64ビット `pggql` `dst_id BIGINT` の間の全単射（Bijection）テーブル（`UNIQUE (job_id, kind, dst_id)`）。 |

### 単一トランザクション・アトミックバッチコミット

すべてのノードバッチおよびエッジバッチは、**1つの PostgreSQL トランザクション内** でアトミックにコミットされます。

1. **冪等性チェック（`CheckBatchInTx`）**: `pgt_meta.batch_log` を `(job_id, phase, batch_seq)` で検索します。
   - 同一の `payload_sha256` を持つバッチが既に記録されている場合、トランザクションは何もせず即座に **No-op として成功** します（コミット応答パケット消失後の再送時に重複挿入を防止）。
   - 異なる `payload_sha256` が記録されていた場合は、`ERR_BATCH_DIGEST_MISMATCH` で即座に中断します。
2. **ステージングとネイティブパック**: `pgx.CopyFrom` で一時ステージングテーブル（`_pgt_stage_nodes` / `_pgt_stage_edges`）へ高速ロードし、`<storage_schema>._ids` で連続した `graphid` 範囲を予約、`<storage_schema>.nodes` または `<storage_schema>.edges` にパック済み `native-typed-v3` 行を挿入し、`pgt_meta.id_map` を更新します。
3. **カーソルと台帳の更新（`RecordBatchInTx`）**: `pgt_meta.batch_log` にバッチ記録を挿入し、`pgt_meta.migration_job` の `last_node_batch` / `last_node_cursor`（または `last_edge_batch` / `last_edge_cursor`）を同一トランザクション内で更新します。

### 状態確認とクラッシュからの再開手順

コンテナの再起動やネットワークタイムアウト、あるいは `--fail-after-batches` によって移行が中断された場合、まず `status` で進捗を確認します。

```bash
pggql-tools status \
  --target-dsn "postgres://postgres@localhost:5432/graphdb?sslmode=disable" \
  --job "job-prod-01"
```

出力例:

```json
{
  "jobId": "6c84fb90-12c4-51e1-840d-7b25c5ee775a",
  "planHash": "8f4b2e9c7a1d6034e5b8c2a190f3d7e6c4b2a8f109e3d5c7b9a1f2e4d6c8b0a2",
  "numericRuleVersion": "rc3-numeric-v1",
  "sourceKind": "postgres",
  "targetGraph": "commerce",
  "shadowGraph": "commerce__mig_202604",
  "storageSchema": "gql_commerce__mig_202604",
  "state": "STAGE_EDGES",
  "epoch": 1,
  "lastNodeBatch": 25,
  "lastNodeCursor": "{\"mappingIndex\":0,\"lastKeys\":[\"cust-125000\"]}",
  "lastEdgeBatch": 40,
  "lastEdgeCursor": "{\"mappingIndex\":0,\"lastKeys\":[\"ord-200000\"]}",
  "verifiedEpoch": 0,
  "verificationStatus": "PENDING"
}
```

永続化されたカーソル位置からそのまま再開します。

```bash
pggql-tools resume --spec job.yaml --job "job-prod-01"
```

`resume` 実行時の動作:
- 残存する古いワーカープロセスをフェンシングするため、`pgt_meta.migration_job.epoch` がインクリメント（`epoch = epoch + 1`）されます。
- `state` が `STAGE_EDGES` であるため、完了済みのノードフェーズ（`STAGE_NODES` / `FINALIZE_NODES`）は完全にスキップされます。
- エッジイテレータは `lastEdgeCursor`（`{"mappingIndex":0,"lastKeys":["ord-200000"]}`）から開き、`batch_seq = 41` から処理を再開します。
- 万一 `VERIFIED` 到達後・`PUBLISHED` 前にクラッシュしていた場合、`resume` はステートを `FINALIZE_GRAPH` に戻し、新しい `epoch` のもとでコンパクション確認と等価性検証を再実行させます。

---

## 7. 3階層（Tier 1〜3）等価性検証（`verify`）

シャドウグラフを公開する前に、`pggql-tools verify` はソースコネクタとターゲットの `pggql` `native-typed-v3` ストレージテーブルとの間の数学的等価性（`spec/MIG-04-equivalence.md`）を3段階で検証します。

| 階層 | フラグ | 検証内容 |
| :---: | :--- | :--- |
| **Tier 1** | `--tier 1` | **構造・濃度不変条件**: 総ノード数 $\|V_S\| = \|V_T\|$、総エッジ数 $\|E_S\| = \|E_T\|$、ラベル別ノードマルチセット件数、ラベル別エッジ件数、`pgt_meta.id_map` の全単射濃度、`_adj_delta = 0`、および **出次数・入次数の分布ヒストグラム** の完全一致。 |
| **Tier 2** | `--tier 2` | **全件属性＆端点マルチセットダイジェスト**: Tier 1 に加え、全ノード・全エッジの正規化 SHA-256 レコードに対する順序非依存の XOR ＋ 256ビットモジュラ加算（`mod 2^256`）ダイジェストを比較。ターゲット属性は `gql.unpack_property_map` からワイヤタグ分岐（`get_byte(gql.property_scalar_send(u.val), 0)`）で正確にアンパックされ、エッジの `src`/`dst` `graphid` は `pgt_meta.id_map` を通じて元のソースキーへ逆写像されて照合されます。 |
| **Tier 3** | `--tier 3` *(デフォルト)* | **境界値センチネル＆トポロジ境界ケース**: Tier 1 + Tier 2 に加え、自己ループ数（`src == dst`）、多重辺グループ数（同一 `(src, dst, label, directed)` で多重度 $> 1$）、および属性境界値センチネル（`INT32_MIN = -2147483648` の `0x15` `DECIMAL(scale=0)` への昇格、`-0.0` と `+0.0` の IEEE-754 符号ビット、NUL 文字 `U+0000` を含む文字列、`DECIMAL` の末尾ゼロスケール保持）を検証します。 |

---

## 8. トラブルシューティング＆パフォーマンスチューニングガイド

### パフォーマンスチューニングガイド

#### 1. `batchRows`（`batch_size`）および `batchBytes` の調整

- **属性サイズが小さいグラフ（CSV や 1行 512 B 未満のリレーショナルデータ）**: `limits.batchRows` を `20000`〜`50000`、`limits.batchBytes` を `67108864`（`64 MiB`）に引き上げることで、バッチごとの `COPY` や `gql.pack_property_map` の SQL オーバーヘッドを削減できます。
- **属性マップが大きいグラフ（Cosmos DB ドキュメントや属性の多い Neo4j ノード）**: 1トランザクションあたりのメモリ消費を抑えるため、`limits.batchRows` を `2000`〜`10000`、`limits.batchBytes` を `33554432`（`32 MiB`）前後に保つことを推奨します。

#### 2. パイプライン並行性（`workers`）

- `internal/pipeline/pipeline.go` は容量 `2` のダブルバッファチャネル（`chan model.Batch`）を備え、ソースコネクタ側のページ取得・パース処理と、ターゲット PostgreSQL 側の `COPY` + `pack_property_map` トランザクション書き込みを別ゴルーチンでオーバーラップ実行します。
- `pgt_meta.migration_job` は決定論的な連番バッチ（`batch_seq = 1, 2, ...`）および `<storage_schema>._ids` での連続ブロック予約を行うため、単一のシャドウグラフに対して1本の書き込みストリームを維持することで `_ids` や `_adj_delta` のロック競合をゼロに抑えます。複数の独立したグラフを同時に移行する場合は、異なる `--job` と `targetGraph` を指定して複数の `pggql-tools` プロセスを並列実行してください。

#### 3. ターゲット PostgreSQL 18 / 19 サーバーパラメータ（`postgresql.conf`）

1,000万件以上のノード・エッジを高速にバルク移行する場合、ターゲット PostgreSQL の以下のパラメータを調整してください。

| PostgreSQL パラメータ | 推奨値 | 理由 |
| :--- | :--- | :--- |
| **`wal_level`** | `replica` *(または `minimal`)* | **必須**: `logical` は使用不可（`pggql` のカスタム Table AM の仕様による制限）。 |
| **`max_wal_size`** | `16GB` – `32GB` | 大量の `COPY`、`gql.pack_property_map`、および `gql.compact()` 実行中の頻繁なチェックポイント発生を抑制します。 |
| **`checkpoint_timeout`** | `15min` – `30min` | `STAGE_NODES` / `STAGE_EDGES` 継続中のチェックポイント書き込み増幅を低減します。 |
| **`maintenance_work_mem`** | `2GB` – `4GB` | B-Tree インデックス更新および `pgt_meta.id_map` / `<storage_schema>._adj_base` のメンテナンスを高速化します。 |
| **`work_mem`** | `128MB` – `256MB` | `CommitNodeBatch`（`gql.pack_property_map` 集約）および `CommitEdgeBatch`（`pgt_meta.id_map` との結合）が一時ファイルにスピルせずメモリ内で完結するようにします。 |
| **`shared_buffers`** | RAM の `25%` – `40%` | `STAGE_EDGES` の端点解決や `verify` 実行時に `pgt_meta.id_map` のインデックスページをバッファキャッシュ上に保持します。 |

### よくある問題とトラブルシューティング

| エラーコード／事象 | 原因 | 解決方法 |
| :--- | :--- | :--- |
| **`ERR_PREFLIGHT_WAL_LEVEL_LOGICAL`** | ターゲット PostgreSQL の `wal_level` が `logical` に設定されている。 | `ALTER SYSTEM SET wal_level = 'replica';` を実行して PostgreSQL を再起動してください。`pggql` の `gql_node` / `gql_edge` Table AM は `replica` または `minimal` が必要です。 |
| **`ERR_PREFLIGHT_EXTENSION`** | ターゲット DB に `pg_gql` 拡張がインストールされていない。 | ターゲット DB に接続し、`CREATE EXTENSION pg_gql;` を実行してください。 |
| **`ERR_DANGLE_EDGE`** (`edge references unmapped src/dst node key`) | `STAGE_EDGES` のエッジが、`STAGE_NODES` でロードされていない始点・終点ノードキーを参照しているか、`job.yaml` の `srcScope` / `dstScope` がノード側の `scope` と一致していない。 | `edges` の `srcScope` / `dstScope` が `nodes` の `scope` 名と完全に一致しているか確認し、参照先の全頂点がソースに存在することを確認してください。 |
| **`ERR_LABEL_BOUNDS`** | 頂点のラベル数が `0` 個または `17` 個以上（`MaxNodeLabels = 16`）、あるいは `mapping.deduplicateLabels: false` の状態で重複ラベルが存在する。 | `job.yaml` で `mapping.deduplicateLabels: true` を設定して重複排除を有効化し、各頂点のラベル数が 1〜16 個になるよう設定してください。 |
| **`ERR_UNSUPPORTED_NESTED`** | `mapping.jsonPolicy` が `"error"` の状態で、ソース属性にネストされた JSON オブジェクトまたは配列が含まれている。 | `job.yaml` で `mapping.jsonPolicy: "stringify"` を設定して正規化 JSON 文字列（`GQL_PROPERTY_STRING`）に変換するか、RFC 6901 JSON Pointer（`cosmos` コネクタ）でネスト属性をフラットに抽出してください。 |
| **`ERR_UNCOMPACTED_DELTA`** | `verify` または `publish` 実行時に `<storage_schema>._adj_delta` に未コンパクション行が残っている。 | `pggql-tools resume --spec job.yaml --job <job_id>` を実行して `FinalizeGraph`（`SELECT gql.compact(<storage_schema>, 4096)` が `0` を返すまで反復）を完了させた後、再度 `verify` を実行してください。 |
| **`ERR_PUBLISH_NOT_VERIFIED`** | 現在の `epoch` に対して `verify` が `PASS` する前に `publish` が実行された（`resume` により `epoch` が進んだ場合など）。 | 先に `pggql-tools verify --spec job.yaml --job <job_id> --tier 3` を実行し、その後に `pggql-tools publish` を実行してください。 |
| `resume` 時の **`plan_hash mismatch`** | `load` 実行後に `job.yaml` が変更された。 | `pgt_meta.migration_job.plan_hash` と一致する元の `job.yaml` に戻すか、新しい `--job <new_job_id>` を指定して新規ジョブとして実行してください。 |
