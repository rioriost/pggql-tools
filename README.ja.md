<div align="center">

# pggql-tools

### PostgreSQL [`pggql`](https://github.com/rioriost/pggql)（ISO/IEC 39075:2024 GQL）向け オフライン・バッチ優先・再開可能グラフ移行＆等価性検証ツールキット

<p>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/Target%20Engine-pggql%201.0.0%2B%20(ISO%20GQL)-007ec6.svg" alt="Target Engine: pggql 1.0.0+ (ISO GQL)"></a>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/PostgreSQL-18%20%7C%2019-336791.svg" alt="PostgreSQL: 18 | 19"></a>
  <a href="https://hub.docker.com/r/rioriost/pggql-tools"><img src="https://img.shields.io/badge/Docker%20Hub-rioriost%2Fpggql--tools-2496ED?logo=docker&logoColor=white" alt="Docker Hub: rioriost/pggql-tools"></a>
  <a href="formal/"><img src="https://img.shields.io/badge/Formal%20Proofs-Lean%204%20%7C%20TLA%2B-2ea44f.svg" alt="Formal Proofs: Lean 4 | TLA+"></a>
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.27.5%2B-00ADD8?logo=go&logoColor=white" alt="Go: 1.27.5+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
</p>

<p>
  <a href="README.md">English</a> | <strong>日本語</strong>
</p>

<p>
  <a href="#-pggql-tools-とは何を解決するツールか"><code>pggql-tools</code> とは？</a> ·
  <a href="#-インストール方法">インストール</a> ·
  <a href="#-5分で試せるエンドツーエンドクイックスタート">クイックスタート</a> ·
  <a href="#-ソースコネクタ設定例-jobyaml">ソースコネクタ</a> ·
  <a href="#-3段階等価性検証-3-tier-equivalence-verification">3段階検証</a> ·
  <a href="#-cli-コマンドリファレンスと終了コード">CLI リファレンス</a> ·
  <a href="#-part-ii-開発者ガイド">開発者ガイド</a> ·
  <a href="#-形式仕様と機械検証済み証明-lean-4--tla">形式検証</a>
</p>

</div>

---

## 🌐 `pggql-tools` とは？何を解決するツールか？

`pggql-tools` はソースを凍結した状態で、頂点・辺とその属性を PostgreSQL の pg_gql グラフに移行する CLI です。以下はこのブランチの仕様です。配布済みの 1.0.0 で得た結果を再利用する際は、[検証記録の制限](production-simulation/README.md)を確認してください。

1. 頂点と辺の外部キーを型とスコープごとに区別し、移行先 ID との対応を記録します。
2. 数値の精度とスケールを含む型付きプロパティを検査します。
3. バッチを COPY で投入し、辺を確定した後に出入両方向の隣接情報を構築します。
4. ジョブ専用スキーマにロードし、検証と権限付与を経て公開します。
5. 構造、全件ダイジェスト、実際の GQL と探索の結果を検査します。

---

# 📖 Part I: ユーザーガイド

## 🔌 対応ソース＆ターゲット一覧

### ソースコネクタ一覧

| ソースコネクタ (`source.kind`) | 対応バージョン / 形式 | ページネーション＆ストリーミング方式 | クラッシュからの再開 | 認証オプション |
| :--- | :--- | :--- | :---: | :--- |
| **CSV ファイル** (`csv`) | RFC 4180 CSV / 任意区切り文字、複数ノード・エッジファイル対応 | バイトオフセット＋行番号ストリーミングリーダー | 対応（`offset` + `line` カーソル） | ローカルファイルシステム / コンテナマウントボリューム |
| **PostgreSQL リレーショナル** (`postgres`) | PostgreSQL 12 – 19 のテーブル、ビュー、任意 SQL クエリ | 主キー範囲並列スライス（`pk_range`）＋キーセットページネーション（`readMode: keyset`） | 対応（ユニット別決定論的キーセットカーソル） | 標準 libpq / `pgx` DSN（`dsnEnv`）、TLS、SCRAM-SHA-256 |
| **Apache AGE** (`age`) | Apache AGE 1.5+（`ag_catalog.ag_graph`、`agtype` 頂点・エッジ） | ラベルテーブル単位の `ag_catalog.graphid` 範囲並列スライス＋キーセット取得 | 対応（`label_id` + `graphid` カーソル） | PostgreSQL DSN（`dsnEnv`）、TLS |
| **Neo4j** (`neo4j`) | Neo4j 4.4+ & 5.x（Community / Enterprise）Bolt v4.4 / v5 | ラベル別インデックス並列スライス（`id_prefix`）＋`elementId` / `id` / ビジネスキー取得 | 対応（ユニット別最終コミット済みキー） | Bolt URI（`uriEnv`）+ Basic 認証（`authEnv` `user:password`）/ TLS |
| **Azure Cosmos DB — NoSQL API** (`cosmos`, `mode: nosql`) | Azure Cosmos DB for NoSQL（JSON Pointer 抽出方式） | マルチコンテナ物理 `PartitionKeyRanges` ラウンドロビン並列取得＋継続トークン | 対応（継続トークン＋キーカーソル） | **Microsoft Entra ID RBAC**（`auth: default_azure_credential`）または共有キー（`key_env` / `authEnv`） |
| **Azure Cosmos DB — Gremlin API** (`cosmos`, `mode: gremlin`) | Azure Cosmos DB for Apache Gremlin（GraphSON 頂点・エッジコンテナ） | マルチコンテナ物理 `PartitionKeyRanges` 並列走査（頂点＋`_isEdge=true` エッジ） | 対応（継続トークン＋キーカーソル） | **Microsoft Entra ID RBAC**（`auth: default_azure_credential`）または共有キー（`key_env` / `authEnv`） |

### ターゲット要件

| 要件項目 | 対応バージョン / 設定 | 備考 |
| :--- | :--- | :--- |
| **PostgreSQL サーバー** | **PostgreSQL 18**（`18.7+`）または **PostgreSQL 19**（`19.0+`） | `server_encoding = 'UTF8'` かつ `wal_level <> 'logical'` が必須 |
| **ターゲット拡張** | **[`pggql`](https://github.com/rioriost/pggql)**（`pg_gql` `1.0.0+`） | ストレージ形式は `native-typed-v3`。移行先の事前確認は `load` 時と、接続先 DSN を設定した `plan` 時に実施します。 |

---

## 📦 インストール方法

### 方法 1: Docker Hub / GHCR コンテナイメージ（依存関係ゼロ・推奨）

マルチアーキテクチャ対応（`linux/amd64`, `linux/arm64`）の公式コンテナイメージを Docker Hub（[`rioriost/pggql-tools`](https://hub.docker.com/r/rioriost/pggql-tools)）および GitHub Container Registry（`ghcr.io/rioriost/pggql-tools`）で公開しています。

```bash
# Docker Hub から取得（または ghcr.io/rioriost/pggql-tools:latest）
docker pull rioriost/pggql-tools:latest

# カレントディレクトリの設定ファイル・CSV をマウントして実行
docker run --rm \
  --network host \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest version
```

macOS 上で [Apple `container`](https://github.com/apple/container) を使用する場合：

```bash
container run --rm \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@192.168.64.2:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest plan -c /work/job.yaml -o /work/plan.json
```

### 方法 2: Homebrew（macOS & Linux）

```bash
# リポジトリの Formula URL から直接インストール
brew install --formula https://raw.githubusercontent.com/rioriost/pggql-tools/main/packaging/homebrew/pggql-tools.rb

# またはローカルのクローンからインストール
brew install --formula ./packaging/homebrew/pggql-tools.rb
```

### 方法 3: ワンラインインストーラスクリプト / ビルド済みバイナリ（macOS, Linux, Windows `amd64` & `arm64`）

```bash
curl -fsSL https://raw.githubusercontent.com/rioriost/pggql-tools/main/tools/install.sh | sh
```

`darwin/{amd64,arm64}`、`linux/{amd64,arm64}`、`windows/{amd64,arm64}` 向けのビルド済みバイナリアーカイブは [GitHub Releases](https://github.com/rioriost/pggql-tools/releases) からも直接ダウンロードできます。

### 方法 4: Debian / Ubuntu `.deb` パッケージ

```bash
# GitHub Releases から .deb パッケージを取得してインストール（ARM 環境では amd64 を arm64 に変更）
curl -LO https://github.com/rioriost/pggql-tools/releases/download/v1.0.0/pggql-tools_1.0.0-1_amd64.deb
sudo apt-get install -y ./pggql-tools_1.0.0-1_amd64.deb

# またはソースツリーから .deb パッケージをローカルビルドしてインストール
sh tools/build-deb-package.sh
sudo apt-get install -y ./pggql-tools_*.deb
```

### 方法 5: Go ツールチェーン（`go install`）

```bash
go install github.com/rioriost/pggql-tools/cmd/pggql-tools@latest
```

---

## ⚡ 5分で試せるエンドツーエンド・クイックスタート

### Step 1: 移行先となる `pggql` データベースコンテナを起動

```bash
docker run -d --name pggql-db \
  -e POSTGRES_PASSWORD=postgres \
  -p 127.0.0.1:5432:5432 \
  rioriost/pggql:1.0.0-pg18

for attempt in {1..45}; do
  docker exec pggql-db pg_isready -h 127.0.0.1 -U postgres -d postgres && break
  sleep 1
done
docker exec pggql-db psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c 'CREATE EXTENSION IF NOT EXISTS pg_gql;'
```

### Step 2: サンプル CSV ファイル（`persons.csv`, `knows.csv`）と `job.yaml` を作成

```bash
cat <<'EOF' > persons.csv
id,name,age,score
101,Alice,34,98.50
102,Bob,29,87.25
103,Carol,41,92.00
EOF

cat <<'EOF' > knows.csv
edge_id,src_id,dst_id,since,weight
5001,101,102,2021,1.5
5002,102,103,2023,2.0
EOF

cat <<'EOF' > job.yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: quickstart_social
  snapshot: "2026-12-13T00:00:00Z"
  consistency: immutable
  csv:
    delimiter: ","
    nodes:
      - path: ./persons.csv
        scope: Person
        keyColumn: id
        keyType: int64
        labels: ["Person"]
        properties:
          name:  { column: name,  type: string }
          age:   { column: age,   type: int64 }
          score: { column: score, type: decimal }
    edges:
      - path: ./knows.csv
        scope: KNOWS
        keyColumn: edge_id
        keyType: int64
        fromScope: Person
        fromColumn: src_id
        fromKeyType: int64
        toScope: Person
        toColumn: dst_id
        toKeyType: int64
        label: KNOWS
        directed: true
        properties:
          since:  { column: since,  type: int64 }
          weight: { column: weight, type: decimal }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: social_graph
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
limits:
  batchRows: 4096
  batchBytes: 8388608
  memoryBytes: 268435456
EOF
```

### Step 3: 移行ワークフローの実行（`plan` → `load` → `status` → `verify` → `publish`）と GQL クエリ確認

```bash
export PGGQL_TARGET_DSN="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"

# 1. ソースの検査とターゲット pggql の Preflight 検証を実行し、決定論的な plan.json を出力
pggql-tools plan --config job.yaml --out plan.json

# 2. ノード・エッジのバッチロード、端点解決、および 出入両方向の隣接リスト構築を実行
pggql-tools load --plan plan.json --report load-report.json

# 3. pgt_meta.migration_job に記録された進捗状態とコミット済みカーソルを確認
pggql-tools status --plan plan.json

# 4. 3段階等価性検証（Tier 1 構造 + Tier 2 全件 SHA-256 + Tier 3 ISO GQL 実行）を実行
pggql-tools verify --plan plan.json --report verify-report.json

# 5. VERIFIED 状態のグラフを PUBLISHED に昇格
pggql-tools publish --plan plan.json --report publish-report.json

# 6. 公開されたグラフに対して ISO/IEC 39075:2024 GQL クエリを実行
docker exec -i pggql-db psql -U postgres -d postgres -v ON_ERROR_STOP=1 -c "
  SELECT count(*) AS knows_edges
  FROM gql.query(
    'social_graph',
    'MATCH (a:Person)-[e:KNOWS]->(b:Person) RETURN a, e, b',
    '{}'::jsonb, 1000000, 60000
  ) AS t(a gql.typed_node_value, e gql.typed_edge_value, b gql.typed_node_value);
"
```

最後のクエリの期待値は `knows_edges = 2` です。

---

## 🗂️ ソースコネクタ設定例（`job.yaml`）

各コネクタの全設定項目、型マッピング規則、境界条件の詳細については [ソースコネクタリファレンス (日本語)](docs/connectors_ja.md)（[English](docs/connectors_en.md)）を参照してください。

### 5.1 CSV（`kind: csv`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: crm_export
  snapshot: "2026-12-13"
  consistency: immutable
  csv:
    delimiter: ","
    hasNull: true
    nullValue: ""
    nodes:
      - path: ./data/accounts.csv
        scope: Account
        keyColumn: account_id
        keyType: string
        labelsColumn: labels
        labelsSeparator: "|"
        properties:
          name:    { column: name,    type: string }
          balance: { column: balance, type: decimal }
          active:  { column: active,  type: bool }
    edges:
      - path: ./data/transfers.csv
        scope: TRANSFER
        keyColumn: tx_id
        keyType: string
        fromScope: Account
        fromColumn: from_account
        fromKeyType: string
        toScope: Account
        toColumn: to_account
        toKeyType: string
        label: TRANSFERRED_TO
        directed: true
        properties:
          amount: { column: amount, type: decimal }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: crm_graph
  mode: create
  storage: native-typed-v3
```

### 5.2 PostgreSQL リレーショナルテーブル（`kind: postgres`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: postgres
  dsnEnv: SOURCE_PG_DSN
  dataset: erp_public
  snapshot: "2026-12-13T00:00:00Z"
  consistency: snapshot
  postgres:
    readMode: keyset
    fetchRows: 5000
    nodes:
      - scope: Customer
        keyColumn: customer_id
        labels: ["Customer"]
        query: |
          SELECT customer_id, full_name, credit_limit, is_vip
          FROM public.customers
          ORDER BY customer_id
        properties:
          name:         full_name
          credit_limit: credit_limit
          is_vip:       is_vip
    edges:
      - scope: PURCHASED_FROM
        keyColumn: order_id
        fromScope: Customer
        fromColumn: buyer_id
        toScope: Customer
        toColumn: seller_id
        label: PURCHASED_FROM
        directed: true
        query: |
          SELECT order_id, buyer_id, seller_id, total_amount
          FROM public.orders
          ORDER BY order_id
        properties:
          total_amount: total_amount
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: erp_graph
  mode: create
  storage: native-typed-v3
```

### 5.3 Apache AGE（`kind: age`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: age
  dsnEnv: SOURCE_AGE_DSN
  dataset: age_social
  snapshot: "v1"
  consistency: frozen
  age:
    graphName: social_age
    fetchRows: 4096
    excludeLabels: ["_ag_label_vertex", "_ag_label_edge"]
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: social_from_age
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
```

### 5.4 Neo4j 5（`kind: neo4j`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: neo4j
  uriEnv: NEO4J_URI          # 例: bolt://localhost:7687 または neo4j+s://...
  authEnv: NEO4J_AUTH        # 例: neo4j:secretpassword
  database: neo4j
  dataset: neo4j_prod
  snapshot: "2026-12-13"
  consistency: frozen
  nodeKey: n.ext_id
  edgeKey: r.ext_id
  neo4j:
    fetchRows: 10000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: neo4j_migrated
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
```

### 5.5 Azure Cosmos DB — NoSQL JSON Pointer モード＆Gremlin モード（`kind: cosmos`）

`pggql-tools` は、本番 Azure 環境で推奨される **パスワードレスな Microsoft Entra ID RBAC（`DefaultAzureCredential` / `auth: default_azure_credential`）** と、**共有キー認証（`key_env` / `authEnv`）** の双方に対応しています（共有キー環境変数を省略した場合、または `auth: default_azure_credential` を指定した場合は自動的に `DefaultAzureCredential` が使用されます）。

#### モード A: NoSQL API + JSON Pointer 抽出モード（`mode: nosql`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  # Microsoft Entra ID RBAC (DefaultAzureCredential) を使用する場合は authEnv を省略
  # （またはコネクタ設定で auth: default_azure_credential を指定）。
  # 共有キー認証を使用する場合は key_env / authEnv に環境変数名を指定します。
  authEnv: COSMOS_KEY
  dataset: cosmos_nosql_social
  snapshot: "2026-12-13"
  consistency: snapshot
  cosmos:
    endpointEnv: COSMOS_ENDPOINT
    database: graphdb
    mode: nosql
    pageSize: 1000
    nodes:
      - container: vertices
        scope: Person
        query: "SELECT * FROM c WHERE c.entityType = @etype ORDER BY c.id"
        parameters:
          - name: "@etype"
            value: "person"
        keyPointer: /id
        keyType: string
        labels: ["Person"]
        properties:
          name:  { pointer: /profile/name,  type: string }
          age:   { pointer: /profile/age,   type: int64 }
          score: { pointer: /metrics/score, type: decimal }
    edges:
      - container: edges
        scope: KNOWS
        query: "SELECT * FROM c WHERE c.entityType = 'edge' ORDER BY c.id"
        keyPointer: /id
        keyType: string
        fromScope: Person
        fromPointer: /fromId
        fromKeyType: string
        toScope: Person
        toPointer: /toId
        toKeyType: string
        label: KNOWS
        directed: true
        properties:
          since: { pointer: /since, type: int64 }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: cosmos_nosql_graph
  mode: create
  storage: native-typed-v3
```

#### モード B: Apache Gremlin API モード（`mode: gremlin`）

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: cosmos_gremlin_social
  snapshot: "2026-12-13"
  consistency: snapshot
  cosmos:
    endpointEnv: COSMOS_ENDPOINT
    database: gremlindb
    mode: gremlin
    pageSize: 1000
    gremlin:
      container: graph
      partitionKeyProperty: pk
      propertyTypes:
        age: int64
        balance: decimal
        name: string
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: cosmos_gremlin_graph
  mode: create
  storage: native-typed-v3
```

---

## 🖥️ CLI コマンドリファレンスと終了コード

### サブコマンドとフラグ一覧

コマンドの実行結果は JSON で標準出力に表示されます。`plan --out plan.json` は、後続の `--plan` で読み込める移行計画を別途保存します。標準出力には計画の概要のみが含まれます。`--report` は実行結果をファイルにも保存します。設定ファイル、入力 CSV、計画、各工程のレポートには異なるパスを指定してください。

`load` で `--job` を指定した場合、以降のコマンドでも同じ値を指定してください。省略時は `--plan` に記録された計画ハッシュからジョブ ID を決定します。

| サブコマンド | 役割 | 主なフラグ |
| :--- | :--- | :--- |
| `pggql-tools plan` | 移行元を調べ、計画ハッシュと入力の指紋を算出します。`target.dsnEnv` の環境変数に接続先が設定されている場合は移行先も事前確認します。 | `-c, --config <file>`（必須）<br>`-o, --out <plan.json>` |
| `pggql-tools load` | ターゲット `pggql` グラフへの段階的バッチ移行（`STAGE_NODES -> FINALIZE_NODES -> STAGE_EDGES -> FINALIZE_GRAPH` および 両方向の隣接構築）を実行します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools resume` | 中断された移行ジョブを `pgt_meta.migration_job` の最終コミット済みバッチカーソルから再開します（コミット済みバッチは冪等にスキップ）。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools status` | `pgt_meta.migration_job` に記録されたジョブの状態、ストレージスキーマ、最終コミット済みノード・エッジカーソルを表示します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>` |
| `pggql-tools verify` | ソースとターゲット `pggql` グラフの間で Tier 1・Tier 2・Tier 3 の3段階等価性検証を実行し、全項目合格（`PASS`）時に `VERIFIED` へ遷移させます。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools publish` | `VERIFIED` 状態のシャドウグラフを `PUBLISHED` に昇格させ、必要に応じてアプリケーション用 DB ロールへ読み取り権限を付与します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--grant-read-role <role>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools version` | バージョン、コミット SHA、ビルド日時、Go バージョン、プラットフォーム、`numericRuleVersion` を JSON 形式で出力します。 | *(なし)* |

### 決定論的終了コード（Exit Codes）

| 終了コード | 定数名 | 意味 |
| :---: | :--- | :--- |
| `0` | `ExitOK` | 正常終了（`verify` の場合は全 Tier が `PASS`）。 |
| `2` | `ExitInvalidInput` | 設定不正、スキーマ・型検証エラー、重複ソースキー、未解決の孤立エッジ端点、または計画ハッシュ不一致（Drift）。 |
| `3` | `ExitResumableStop` | 一時的な通信障害やロック競合。原因が解消したら、ロード中の停止には `resume` を使い、他の工程では停止したコマンドを再実行します。 |
| `4` | `ExitVerifyFailed` | `pggql-tools verify` で構造・SHA-256 ダイジェスト・GQL 実行結果のいずれかに不一致が検出された（`status: "FAIL"`）。公開はブロックされます。 |
| `5` | `ExitVerifyIncomplete` | `pggql-tools verify` が中断された、または全3段階の検証を完了できなかった（`status: "INCOMPLETE"`）。公開はブロックされます。 |

---

## 🛡️ 3段階等価性検証（3-Tier Equivalence Verification）

`verify` は `FINALIZE_GRAPH` 以降で実行します。開始時に以前の合格を失効させます。再検証で失敗または中断した場合は公開できません。公開後の監査では公開状態を維持します。

| 段階 | 主な検査 |
|---|---|
| 1 | 件数、ラベル、頂点・辺の ID 対応、バッチの連続性、両方向の隣接表と辺の全件照合 |
| 2 | 凍結元の再走査、頂点・辺の外部キー、端点、型付き属性を含む SHA-256 多重集合の比較と標本照合 |
| 3 | GQL での件数、実体化の標本、出入両方向の 1 ホップ探索 |

`publish` は計画、ジョブ、スキーマ OID、世代、最新の合格記録を照合し、スキーマ名変更、権限付与、台帳更新を一括でコミットします。

---

## ⚙️ 運用・再開（Resume）・セキュリティのベストプラクティス

- **中断されたジョブの再開（`pggql-tools resume`）**:
  各バッチの移行データ、ID 対応表、`pgt_meta.batch_log` のダイジェストとカーソルは同一トランザクションで確定します。連続して確定した位置は別途 `pgt_meta.migration_job` に記録されます。ロードを再開するには元の計画を指定します。
  ```bash
  pggql-tools resume --plan plan.json
  ```
  再開時には入力の指紋を再取得し、連続して確定した位置から再開します。DB のスナップショット名だけでは不変性を保証できないため、公開まで入力を凍結してください。
- **旧台帳からのアップグレード**　新旧の CLI を同じ移行先で並行実行しないでください。旧台帳に挿入・全件削除の検知機能を追加する際、最初の `load`、`resume`、`verify` または `publish` で、そのデータベース内の所有権記録がある全 `VERIFIED` ジョブが一度だけ `FINALIZE_GRAPH` に戻ります。各ジョブで元の計画を使って `verify` を実行し、合格後に `publish` してください。`PUBLISHED` のグラフは公開状態を維持します。
- **既存グラフの扱い**　`create` は既存の公開名を拒否します。旧台帳に所有権記録や辺の対応表がないジョブは再開できません。既存グラフを残し、新しい名前で再移行してください。
- **メモリ**　`limits.memoryBytes` は処理中バッチの見積もりに適用します。読み取りバッファ、ソート、一時領域、PostgreSQL の使用量は別途計測してください。

- **セキュリティ推奨事項**:
  - **最小権限のソース接続**: ソース DB からの抽出には読み取り専用ロール（Read-Only Role）を使用してください。
  - **パスワードレス認証の活用**: Azure Cosmos DB では、固定マスターキーではなく Microsoft Entra ID RBAC（`DefaultAzureCredential` / Managed Identity）の利用を推奨します。
  - **シークレットの外部管理**: 認証情報は `job.yaml` に直接記述せず、必ず `dsnEnv`、`uriEnv`、`authEnv`、`endpointEnv` を介して環境変数から注入してください。
  - **通信の暗号化**: PostgreSQL DSN では `sslmode=verify-full`、Neo4j では `neo4j+s://` / `bolt+s://`、Azure Cosmos DB では `https://` エンドポイントを使用してください。

---

# 🛠️ Part II: 開発者ガイド

## 🏗️ 内部アーキテクチャとパイプライン設計

インタラクティブな視覚仕様書は [`docs/architecture.html`](docs/architecture.html) で閲覧でき、パッケージ設計や実装の詳細は [開発者ガイド (日本語)](docs/developer_guide_ja.md)（[English](docs/developer_guide_en.md)）に記載されています。

```mermaid
flowchart LR
    subgraph Source["1. ソースコネクタ (internal/source/*)"]
        Reader["SourceReader\n(csv | postgres | age | neo4j | cosmos)\nキーセット / 継続トークンページネーション"]
    end

    subgraph Pipeline["2. 省メモリストリーミング (internal/pipeline)"]
        Chan["有界バッチチャネル\nlimits.memoryBytes"]
    end

    subgraph Writer["3. ターゲット Writer & 台帳 (internal/target/pggql & internal/ledger)"]
        Stage["TEMP / UNLOGGED ステージング\npgx.CopyFrom (_pgt_stage_*)"]
        IDMap["全単射 ID マッピング台帳\npgt_meta.id_map, edge_map, batch_log"]
        Tables["pggql native-typed-v3 テーブル\n<schema>._ids, .nodes, .edges\ngql.pack_property_map (0x11..0x15)"]
        Compact["隣接リスト Compaction\nOUT + IN -> chunk-v2 _adj_base\n+ ANALYZE"]
        Stage --> IDMap --> Tables --> Compact
    end

    subgraph Verify["4. 3段階検証器 & 公開 (internal/verify)"]
        V["verify.Verifier\nTier 1: 件数・ラベル・次数・_adj_delta=0\nTier 2: 正規化マルチセット SHA-256 ダイジェスト\nTier 3: 実機 ISO GQL gql.query()"]
        Pub["PublishGraph\nSchema rename + PUBLISHED + GrantReadPrivileges (--grant-read-role)"]
        V --> Pub
    end

    Reader -->|"ノード完了後にエッジをストリーム"| Chan --> Stage
    Compact --> V
```

---

## 📂 リポジトリ構成

```text
pggql-tools/
├── cmd/
│   └── pggql-tools/          # CLI エントリポイント (plan, load, resume, status, verify, publish, version)
├── internal/
│   ├── model/                # 正規化 Key (0x01..0x03)、Value/Scalar (0x11..0x15)、Batch ダイジェスト、識別子・ラベル検証
│   ├── config/               # JobConfig YAML/JSON パーサー、既定値適用、バリデーション、PlanDocument SHA-256 算出
│   ├── source/               # Reader / Iterator インターフェースと 5 種類のソースコネクタ実装:
│   │   ├── csv/              #   - RFC 4180 CSV ストリーミングリーダー（バイトオフセット・行番号カーソル対応）
│   │   ├── postgres/         #   - PostgreSQL リレーショナルリーダー（keyset / repeatable-read snapshot 対応）
│   │   ├── age/              #   - Apache AGE リーダー（独自 agtype パーサー・numeric センチネル処理内蔵）
│   │   ├── neo4j/            #   - Neo4j 5 Bolt v5 リーダー（決定論的キーセットページネーション）
│   │   ├── cosmos/           #   - Azure Cosmos DB リーダー（NoSQL JSON Pointer モード & Gremlin GraphSON モード）
│   │   └── factory/          #   - JobConfig からのコネクタ生成ファクトリ
│   ├── ledger/               # pgt_meta スキーマ管理 (migration_job, graph_owner, id_map, edge_map, batch_log, checks) と UUID 正規化
│   ├── target/pggql/         # Preflight 検査、pgx.CopyFrom バッチ投入、端点解決、CSR rebuild、publish 処理
│   ├── pipeline/             # ヒープ上限付きノード・エッジストリーミング実行パイプライン
│   ├── verify/               # Tier 1（構造）、Tier 2（正規化 SHA-256）、Tier 3（実機 ISO GQL）等価性検証器
│   ├── plan/                 # ソース検査＋ターゲット Preflight プランナー
│   ├── job/                  # 各 CLI サブコマンドの実行オーケストレーター
│   └── report/               # 構造化 JSON レポート出力 (apiVersion: pggql.tools/v1alpha1)
├── spec/
│   ├── MIG-01-type-mapping.md # 値ドメイン、ワイヤタグ 0x11..0x15、INT32_MIN 昇格、Decimal スケール保持仕様
│   ├── MIG-02-key-mapping.md  # 正規化キー符号化 (0x01..0x03)、id_map 全単射、エッジ端点参照整合性仕様
│   ├── MIG-03-recovery.md     # 8状態再開可能バッチ状態機械＆単一トランザクションコミットプロトコル
│   └── MIG-04-equivalence.md  # グラフ同型性定義＆Tier 1/2/3 等価性検証仕様
├── formal/
│   ├── Migration.lean        # Lean 4 による MIG-01, MIG-02, MIG-03 の機械検証済み定理証明（sorry ゼロ）
│   └── tla/Recovery.tla      # TLA+ によるクラッシュリカバリ状態機械と安全性不変条件モデル
├── infra/
│   ├── main.bicep            # Azure Cosmos DB (NoSQL & Gremlin) + Entra ID RBAC 検証環境構築用 Bicep
│   └── modules/              # Bicep モジュール群 (cosmos.bicep, cosmos-data.bicep, network-perimeter.bicep)
├── packaging/
│   └── homebrew/             # Homebrew Formula (pggql-tools.rb)
├── tools/                    # インストーラ (install.sh)、Debian パッケージビルダー (build-deb-package.sh) 等
└── docs/
    ├── architecture.html     # インタラクティブ視覚アーキテクチャ仕様書
    └── dockerhub_overview.md # Docker Hub (rioriost/pggql-tools) 用オーバービュー
```

---

## 🧪 ソースからのビルドとテスト実行

### 前提条件

- **Go**: `1.27.5+`
- **コンテナランタイム**（PostgreSQL 18 / 19 上の `pggql` に対する E2E テスト用）: [Apple `container`](https://github.com/apple/container) または `docker`
- **Lean 4**（任意、`formal/Migration.lean` の定理証明を検証する場合）: `leanprover/lean4`

### ビルド・単体テスト・静的解析・パッケージング

```bash
# ./bin/pggql-tools バイナリのビルド
make build

# Go テストを競合検出付きで実行
make test

# go vet による静的解析
make vet

# Lean 4 形式証明の検証（sorry が 0 件であることを確認）
lean formal/Migration.lean
```

リリース成果物やコンテナの検証ターゲット：

```bash
# 形式検証、コンテナビルド、コンテナテスト、Debian パッケージ生成
make test-formal
make docker-build
make docker-test
make package-deb
```

### PostgreSQL 18・19 の E2E テストと Azure Cosmos DB 構成の事前確認

```bash
# PG18 と PG19 の使い捨てコンテナで実行。Docker、psql、Python 3 が必要です。
PGGQL_CONTRACT_TESTS=1 sh tools/test-pggql-compat.sh rioriost/pggql:1.0.0-pg18 55418
PGGQL_CONTRACT_TESTS=1 sh tools/test-pggql-compat.sh rioriost/pggql:1.0.0-pg19 55419

# 任意の Azure 構成プレビュー。AZURE_LOCATION、TEST_ENV、DEVELOPER_IP（公開 IPv4）を指定してください。
az deployment sub what-if --location "$AZURE_LOCATION" --template-file infra/main.bicep \
  --parameters environmentName="$TEST_ENV" location="$AZURE_LOCATION" \
    developerPrincipalId="$(az ad signed-in-user show --query id -o tsv)" developerIp="$DEVELOPER_IP"
```

プレビューを確認して環境を作成する場合は、同じ引数で `az deployment sub what-if` を `az deployment sub create` に変更します。Azure リソースの利用料が発生します。

---

## 📐 形式仕様と機械検証済み証明（Lean 4 & TLA+）

Lean は抽象モデルの性質を検証します。実装との対応は Go と共通のキー符号化例、PG18・19 の回帰試験、TLC の有限状態検査（`make test-tla`）で確認します。

| 仕様書 / 検証コード | 定理・不変条件 | 機械検証された性質 |
| :--- | :--- | :--- |
| [`spec/MIG-01-type-mapping.md`](spec/MIG-01-type-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T1**: `unpack_pack_id`<br>**T2**: `pack_int32Min_promotes_to_decimal` | すべての `Scalar`（`bool`, `int32`, `float64Bits`, `utf8`, `decimal`）が `native-typed-v3` のワイヤタグ `0x11..0x15` を介して無劣化で往復変換され、`-2147483648`（`INT32_MIN`）が `scale = 0` の `GQL_PROPERTY_EXACT`（`0x15`）へ決定論的に昇格されることを証明。 |
| [`spec/MIG-02-key-mapping.md`](spec/MIG-02-key-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T3**: `decodeKey_encodeKey` & `encodeKey_injective`<br>**T4**: `IdMap.toDst_injective`<br>**T5**: `mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id`, `mapEdge_injective` | 型付きキーのモデルの単射性、端点対応の保存。バイト列については Go と Lean で同じ例をテスト。 |
| [`spec/MIG-03-recovery.md`](spec/MIG-03-recovery.md)<br>[`formal/Migration.lean`](formal/Migration.lean)<br>[`formal/tla/Recovery.tla`](formal/tla/Recovery.tla) | **T6**: `applyBatch_idempotent`<br>**TLA+ Safety**: `NoDuplicateNodes`, `NoDanglingEdges`, `NoUncompactedDeltaOnVerify`, `PublishedImpliesVerified` | クラッシュや ACK 消失後のバッチ再適用が完全に冪等（`applyBatch (applyBatch st b) b = applyBatch st b`）であり、未圧縮の `_adj_delta` や未検証の Epoch を持つグラフが `VERIFIED` や `PUBLISHED` に到達しないことを検証。 |
| [`spec/MIG-04-equivalence.md`](spec/MIG-04-equivalence.md) | 3段階グラフ同型性検証仕様 | 頂点・エッジ全単射 $\phi_V, \phi_E$、タグ分岐 SQL スカラー抽出式、全件 SHA-256 マルチセット比較、および ISO GQL クエリ実行等価性を定義。 |

---

## 本番規模試験の記録と再検証

[2026年12月のAzure再検証](production-simulation/results/azure-20261217/README.ja.md)では、tiny・P0・P1の全70件でデータとジョブ状態が一致しました。初回に2 GiBを超えた16件は先読み量を制限して再検証し、すべて2 GiB未満でした。P2・P3の56件は未実施です。

[P1全28ケースの性能比較](production-simulation/results/azure-p1-solo-20261218/README.ja.md)では、PG18・PG19の単独実行を各2回、同時実行を各1回行い、全84試行が合格しました。同じ版で比べると、単独実行では**通常ロードが平均15.8%、障害復旧時の再開が9.0%、検証が30.7%短縮**しました。両PGが完了するまでの時間は順次実行で50.3%延びました。[工程別の時間と移行元VMのCPU待ち](production-simulation/README.md#azure-p1-results-for-all-28-cases)も記録しています。

[Cosmos DBのAzure P0追試](production-simulation/results/azure-p0-cosmos-live-20261219/README.ja.md)では、実際のHTTP 429と通信遮断からの復旧をPG18・PG19で確認しました。NoSQLとGremlin格納形式の全8件が合格し、ロード中の429は24回すべてで再試行に成功しました。

[長時間タイムアウトとリージョン切り替えのP0試験](production-simulation/results/azure-p0-cosmos-geo-20261219/README.ja.md)では、330秒の通信遮断とWest US 2からWest US 3への強制フェールオーバーを実施し、PG18・PG19の全8件が合格しました。復旧後に古いHTTP/2接続を再利用して再び待たされる問題も修正しました。

[追加修正後の Azure P0 再検証](production-simulation/results/azure-p0-cosmos-rc-20261219/README.ja.md)では、Cosmos DB の通常移行・障害復旧24件が合格しました。8回の中断でページ途中の再開位置を確認し、全件で公開後の458,000行が一致しました。再実行時の追加書き込みは0行でした。

[Azure P0障害復旧試験](production-simulation/results/azure-p0-bastion-20261218/README.ja.md)では、Pod Aの12件とPod C再試験の8件が合格しました。Azure Bastion経由で接続し、5回のVM再起動でsystemdによる自動再開を確認しました。Pod Cでは再起動後もマネージドIDで両コンテナを照合しました。

[2027年1月以降のP2・P3検証計画](production-simulation/results/azure-p2-p3-plan-202701/README.ja.md)では、P1実測から各28件を2回ずつ実行する場合の合計を約193時間、6,515米ドルと見積もりました。P2の実測後にP3の予算を見直します。

[Azure P1の追加試験](production-simulation/results/azure-p1-20261218/README.ja.md)では、検証が遅くなった8経路を各2回測定しました。全16試行で公開後の全件ハッシュが一致し、検証時間の平均は前回の単発値から74.5〜84.6%短縮しました。Neo4j 5.26の通常移行ではロードがPG18で平均16.20秒、PG19で12.75秒延びました。

[同じVMでの追加調査](production-simulation/results/azure-neo4j526-load-20261218/README.ja.md)では、新旧CLIのロード時間の差はPG18で平均+0.18秒、PG19で+0.38秒でした。書き込み途中にチェックポイントが入ると、エッジ表のVACUUMにかかる時間がWALの圧縮方式で大きく変わりました。以後の検証では両PGに `zstd` を指定します。

[両PGを `zstd` に統一したAzure P1再検証](production-simulation/results/azure-neo4j526-zstd-20261218/README.ja.md)では、Neo4j 5.26の通常移行12件すべてが合格しました。単独実行では同時実行に比べてロードがPG18で平均29.76秒、PG19で28.61秒短くなりました。今後の性能比較では同じ移行元VMを使うPG18とPG19を1件ずつ実行します。

[P1のローカル調査](production-simulation/results/load-timing-20261218/README.ja.md)では、ロード完了時にエッジ対応表の統計を更新すると、検証中の再走査が両PGで解消しました。統計更新の負担はPG18で平均0.219秒、PG19で平均0.167秒でした。各6組の比較では、初回に観測した約10〜13秒のロード時間増加は再現しませんでした。

旧版ではローカル9件と Azure 94件のレシートに PASS が記録されています。Azure の計画は通常70件と障害56件です。障害記録は24件にとどまり、P2は14件で工程資料が不足し、P3は通常14件中10件で書き込みが0件でした。全経路の初回所要時間、復旧、2 GiB 未満のメモリ使用量は未確認です。新しい判定基準と再実行手順は[検証基盤の説明](production-simulation/README.md)を参照してください。

---

## 📚 ドキュメント一覧・コントリビューション・ライセンス

### ドキュメント一覧

| ドキュメント | 英語 (English) | 日本語 |
| :--- | :--- | :--- |
| **メイン概要＆クイックスタート** | [README.md](README.md) | [README.ja.md](README.ja.md) |
| **インタラクティブ視覚アーキテクチャ仕様書** | [docs/architecture.html](docs/architecture.html) | [docs/architecture.html](docs/architecture.html) |
| **ソースコネクタ詳細ガイド** | [docs/connectors_en.md](docs/connectors_en.md) | [docs/connectors_ja.md](docs/connectors_ja.md) |
| **開発者＆内部設計ガイド** | [docs/developer_guide_en.md](docs/developer_guide_en.md) | [docs/developer_guide_ja.md](docs/developer_guide_ja.md) |
| **大規模本番想定検証（`tiny`–`P3`）** | [production-simulation/README.md](production-simulation/README.md) | — |
| **Docker Hub 概要ページ** | [docs/dockerhub_overview.md](docs/dockerhub_overview.md) | — |
| **移行基本契約仕様（`MIG-01`–`MIG-04`）** | [spec/MIG-01-type-mapping.md](spec/MIG-01-type-mapping.md) · [MIG-02](spec/MIG-02-key-mapping.md) · [MIG-03](spec/MIG-03-recovery.md) · [MIG-04](spec/MIG-04-equivalence.md) | — |
| **形式検証コード（Lean 4 & TLA+）** | [formal/Migration.lean](formal/Migration.lean) · [formal/tla/Recovery.tla](formal/tla/Recovery.tla) | — |

### コントリビューション・ガバナンス・ライセンス

- **コントリビューションガイド**: [CONTRIBUTING.md](CONTRIBUTING.md)
- **セキュリティポリシー**: [SECURITY.md](SECURITY.md)
- **行動規範 (Code of Conduct)**: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **変更履歴 (Changelog)**: [CHANGELOG.md](CHANGELOG.md)
- **ライセンス**: [MIT License](LICENSE) の下で公開されています。
