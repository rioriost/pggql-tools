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
| 2. ロード | `pggql-tools load` | `PLANNED` → `FINALIZE_GRAPH` | 頂点と辺をバッチ処理し、非公開グラフを圧縮します。 |
| 3. `status` | — | 状態、確定バッチ番号、カーソルを確認します。 |
| 4. `resume` | — | 中断時のみ、元の計画、ジョブ ID、固定した移行元を使って再開します。 |
| **5. Verify（検証）** | `pggql-tools verify` | `FINALIZE_GRAPH` → `VERIFIED` | ソースコネクタのストリームと、`pggql` `native-typed-v3` ターゲットテーブルからアンパックしたデータを比較する3階層等価性検証（`MIG-04`）を実行し、現在の `epoch` に対する検証結果を記録します。 |
| 6. `publish` | `VERIFIED` → `PUBLISHED` | 最新の検証結果を確認し、未使用のグラフ名で公開します。 |

---

## 2. CLI リファレンスと決定論的終了コード

### サブコマンド一覧

```bash
# 1. 決定論的な移行計画と事前チェックレポートの生成
pggql-tools plan --config job.yaml --out plan.json

# 2. シャドウグラフへのバルクロード実行
pggql-tools load --plan plan.json --job job-prod-01

# 3. pgt_meta.migration_job から実行中またはクラッシュ後の進捗を確認
pggql-tools status --plan plan.json --job job-prod-01

# 4. 中断・クラッシュしたジョブを最後の永続化カーソルから再開
# pggql-tools resume --plan plan.json --job job-prod-01

# 5. Tier 1 / Tier 2 / Tier 3 の等価性検証を実行
pggql-tools verify --plan plan.json --job job-prod-01 --report verify.json

# 6. verify 成功後に公開。必要なら --grant-read-role gql_reader を追加。
pggql-tools publish --plan plan.json --job job-prod-01

# ビルドバージョンの表示
pggql-tools version
```

### 決定論的終了コード（Exit Codes）

`pggql-tools` は、CI/CD パイプラインや Kubernetes Job が「設定エラー」「再開可能な一時停止」「検証不一致」を確実に判別できるよう、厳密な終了コード（`internal/report/report.go`）を返します。

| 終了コード | 定数名 | 意味 | 主な原因と対処方法 |
| :---: | :--- | :--- | :--- |
| **`0`** | `ExitOK` | 正常終了 | コマンドが正常に完了（`plan`、`load`、`status`、`resume`、`PASS` 判定の `verify`、`publish`）。 |
| **`2`** | `ExitInvalidInput` | 入力不正／事前チェック失敗 | CLI フラグ不足、`job.yaml` の構文・スキーマ不正、`resume` 時の `plan_hash` 不一致、`pg_gql` 拡張未導入、`wal_level = logical`、未サポート属性値（`NaN`、`±Infinity`、ネストされたマップ、17個以上のラベル）。設定またはターゲット PostgreSQL の設定を修正してください。 |
| `3` | `ExitResumableStop` | `status` → `resume` | ジョブ競合、キャンセル、再試行可能な接続エラーなど。まず状態を確認します。 |
| **`4`** | `ExitVerifyFailed` | 等価性検証の不一致 | `pggql-tools verify` が Tier 1（件数・次数分布）、Tier 2（SHA-256 マルチセットダイジェスト）、または Tier 3（境界値・自己ループ・多重辺）の不一致を検出。**公開（`publish`）せず**、`verify.json` を確認してください。 |
| `5` | `ExitVerifyIncomplete` | `verify` | 検証処理またはレポート出力に失敗しました。原因を解消し再検証します。 |

---

## 3. `job.yaml` 設定スキーマ完全リファレンス

以下のフィールド名をそのまま使用します。実行前に移行元と移行先の接続文字列を `PGGQL_SOURCE_DSN` と `PGGQL_TARGET_DSN` に設定し、検証完了まで移行元を固定してください。

### 標準的な `job.yaml` の構造

```yaml
apiVersion: pggql.tools/v1alpha1

source:
  kind: postgres
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  dsnEnv: PGGQL_SOURCE_DSN
  postgres:
    nodes:
      - scope: customers
        query: SELECT customer_id, full_name FROM public.customers
        keyColumn: customer_id
        labels: [Customer]
        properties:
          name: full_name
    edges:
      - scope: referrals
        query: SELECT referral_id, customer_id, referrer_id FROM public.referrals
        keyColumn: referral_id
        label: REFERRED_BY
        fromScope: customers
        fromColumn: customer_id
        toScope: customers
        toColumn: referrer_id
        directed: true
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: commerce
mapping:
  labels: deduplicate
  unsupported: fail
limits:
  batchRows: 4096
  batchBytes: 8388608
  memoryBytes: 268435456
```

### 概念スキーマおよびランタイムフィールド一覧

`--job` でジョブ名を指定し、各コマンドで同じ名前を使用します。UUID 以外のジョブ名は決定論的に UUID に変換されます。
| 項目 | 必須または既定値 | 用途 |
|---|---|---|
| `apiVersion` | `pggql.tools/v1alpha1` | 必須のスキーマバージョン |
| `source.kind` | — | 必須。csv、postgres、age、neo4j、cosmos |
| `source.dataset`, `source.snapshot` | — | 固定した移行元データの識別子。必須 |
| `target.dsnEnv` | — | 接続文字列の環境変数名。必須 |
| `target.graph` | — | 新規グラフ名。必須 |
| `target.mode` | `create` | 新規作成のみ対応 |
| `target.storage` | `native-typed-v3` | 対応ストレージ形式 |
| `mapping.labels` | `preserve` | 重複を除くには `deduplicate` |
| `mapping.unsupported` | `fail` | 未対応型で停止 |
| `limits.batchRows` | 4096 | バッチ行数上限 |
| `limits.batchBytes` | 8388608 | バッチのバイト数目安 |
| `limits.memoryBytes` | 268435456 | batchBytes 以上 |
| `limits.workers` | 0 | 自動設定 |


> 各ソースコネクタ（`csv`、`postgres`、`age`、`neo4j`、`cosmos`）の固有設定については、**[ソースコネクタ・リファレンス](connectors_ja.md)** を参照してください。

---

## 4. `plan.json` の詳細とターゲット事前チェック（Preflight Checks）

`pggql-tools plan --config job.yaml --out plan.json` を実行すると、グラフデータを一切変更することなく、ソースデータセットとターゲット PostgreSQL インスタンスの双方を検証します。

### 生成した計画の確認

```bash
jq '{apiVersion, planHash, numericRuleVersion, sourceFingerprint, estimatedNodes, estimatedEdges, supportsResume, targetPreflight, target: .config.target}' plan.json
```

### `plan.json` の各フィールド解説

- `planHash` は設定、移行元フィンガープリント、数値規則バージョンから計算されます。
- **`numericRuleVersion`**: 常に `"rc3-numeric-v1"` が記録され、`MIG-01` の数値境界・精度保持規約（`INT32_MIN = -2147483648` の `GQL_PROPERTY_EXACT` `0x15` への昇格、および `DECIMAL` の末尾ゼロスケール保持）を固定します。
- **`sourceFingerprint`**: `source.Inspect(ctx)` が返すソースデータベース／コンテナ／ファイル群の決定論的フィンガープリントです。
- **`estimatedNodes` / `estimatedEdges`**: 移行前に推定されたノード数およびエッジ数です。
- **`supportsResume`**: ソースコネクタが決定論的カーソルによるレジュームをサポートしているかを示します（標準の5コネクタすべてで `true`）。

### ターゲット事前チェック（`PreflightCheck`）

事前チェックでは PostgreSQL のバージョンを取得し、UTF-8、WAL 設定、`pg_gql`、数値変換を確認します。非公開グラフの作成時にストレージ形式 `native-typed-v3` を確認します。

---

## 5. シャドウグラフ分離とゼロダウンタイム・アトミック公開

### `pgt_mig_<uuid>`

稼働中の本番グラフに直接数百万件の頂点や辺を書き込むと、ロード途中の部分グラフや未コンパクションの `_adj_delta` 行、端点が未解決のエッジが並行実行中の `gql.query(...)` クエリから見えてしまう問題が生じます。

`pggql-tools` は **シャドウグラフ分離（Shadow Graph Isolation）** によって移行途中のデータ露出を完全に防ぎます。

1. `pgt_mig_` にハイフンを除いたジョブ UUID を付けた非公開グラフを作成します。
2. ストレージスキーマを確認し、PUBLIC の権限を取り消します。
3. 公開前に非公開グラフへのロードと圧縮を完了します。移行先には新しいグラフ名を指定してください。

### ゼロダウンタイム・アトミック公開（`pggql-tools publish`）

`verify` 成功後に同じ計画とジョブ ID で公開します。読み取り用ロールを作成していない場合は最後のオプションを省略します。

```bash
pggql-tools publish \
  --plan plan.json \
  --job "job-prod-01" \
  --grant-read-role "gql_reader"
```

公開トランザクション（`internal/target/pggql/writer.go`）の内部動作は以下の通りです。

1. グラフの所有情報と最新の検証結果を確認します。
2. 非公開スキーマを未使用の移行先名へ変更します。既存のグラフは置き換えられません。
3. `--grant-read-role` 指定時に読み取り権限を付与します。
4. スキーマ変更、権限付与、`PUBLISHED` への更新を同じトランザクションで確定します。

---

## 6. レジューム（再開）・クラッシュリカバリと台帳ステートマシン

すべての移行状態はターゲット PostgreSQL 内の専用スキーマ `pgt_meta`（`internal/ledger/ledger.go`）に永続化されるため、外部のステートファイルや調整サーバーは不要です。

### `pgt_meta` 台帳スキーマ構成

| テーブル名 | 主キー | 主要カラムと役割 |
| :--- | :--- | :--- |
| `pgt_meta.migration_job` | `job_id` | 計画のハッシュ、状態、確定済みカーソル |
| `pgt_meta.batch_log` | `job_id, phase, batch_seq` | `cursor_lo`, `cursor_hi`, `row_count`, `payload_sha256`, `committed_at` |
| `pgt_meta.id_map` | `job_id, src_namespace, src_key` | 頂点 ID |
| `pgt_meta.edge_map` | `job_id, src_key` | 辺 ID |

### 単一トランザクション・アトミックバッチコミット

すべてのノードバッチおよびエッジバッチは、**1つの PostgreSQL トランザクション内** でアトミックにコミットされます。

1. **冪等性チェック（`CheckBatchInTx`）**: `pgt_meta.batch_log` を `(job_id, phase, batch_seq)` で検索します。
   - 同一の `payload_sha256` を持つバッチが既に記録されている場合、トランザクションは何もせず即座に **No-op として成功** します（コミット応答パケット消失後の再送時に重複挿入を防止）。
   - 異なる `payload_sha256` が記録されていた場合は、`ERR_BATCH_DIGEST_MISMATCH` で即座に中断します。
2. データをステージングし、グラフのレコードと頂点または辺の ID 対応を保存します。
3. 確定済みバッチを記録し、連続して完了したバッチまでカーソルを進めます。

### 状態確認とクラッシュからの再開手順

中断したら再開前に状態を確認します。

```bash
pggql-tools status \
  --plan plan.json \
  --job "job-prod-01"
```

`state`、`lastNodeBatch`、`lastEdgeBatch` と対応するカーソルを確認します。中断したロードを次のコマンドで再開します。

```bash
pggql-tools resume --plan plan.json --job job-prod-01
```

元の計画、移行元、移行先を維持します。公開前に検証を実行してください。

バッチの進捗を PostgreSQL に記録する際、60秒以内に応答がなければ終了コード `3` で停止します。応答が届かなくても更新が確定している場合があります。接続が回復したら `status` で状態を確認し、同じジョブの `resume` を実行してください。

---

## 7. 3階層（Tier 1〜3）等価性検証（`verify`）

`verify` の JSON レポートで次の3階層の結果を確認します。

| 階層 | レポート | 検証項目 |
| :---: | :--- | :--- |
| Tier 1 | `tier1` | 件数、ID 対応、ラベル、次数、隣接情報 |
| Tier 2 | `tier2` | 移行元と移行先の頂点・辺のダイジェスト |
| Tier 3 | `tier3` | GQL による頂点・辺の件数を含むグラフ照会 |

---

## 8. トラブルシューティング＆パフォーマンスチューニングガイド

### パフォーマンスチューニングガイド

#### 1. `batchRows`（`batch_size`）および `batchBytes` の調整

- **属性サイズが小さいグラフ（CSV や 1行 512 B 未満のリレーショナルデータ）**: `limits.batchRows` を `20000`〜`50000`、`limits.batchBytes` を `67108864`（`64 MiB`）に引き上げることで、バッチごとの `COPY` や `gql.pack_property_map` の SQL オーバーヘッドを削減できます。
- **属性マップが大きいグラフ（Cosmos DB ドキュメントや属性の多い Neo4j ノード）**: 1トランザクションあたりのメモリ消費を抑えるため、`limits.batchRows` を `2000`〜`10000`、`limits.batchBytes` を `33554432`（`32 MiB`）前後に保つことを推奨します。

#### 2. パイプライン並行性（`workers`）

`PGGQL_WRITER_WORKERS` は `limits.workers` より優先されます。自動設定は最大4、明示指定は最大32です。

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
| **`ERR_DANGLE_EDGE`** (`edge references unmapped src/dst node key`) | `STAGE_EDGES` のエッジが、`STAGE_NODES` でロードされていない始点・終点ノードキーを参照しているか、`job.yaml` の `fromScope` / `toScope` がノード側の `scope` と一致していない。 | `edges` の `fromScope` / `toScope` が `nodes` の `scope` 名と完全に一致しているか確認し、参照先の全頂点がソースに存在することを確認してください。 |
| Labels | `mapping.labels` | ラベル数を確認し、重複を除くには `deduplicate` を指定します。 |
| Properties | JSON | ネストした値は対応するスカラー値に変換します。 |
| 検証未完了 | `verify` | エラー原因を解消し再検証します。 |
| 公開不可 | `publish` | 対象のグラフと計画で検証に合格したことを確認します。 |
| 計画の不一致 | `resume` | 元の計画と移行元を復元します。 |
