<div align="center">

# pggql-tools

### PostgreSQL [`pggql`](https://github.com/rioriost/pggql)（ISO/IEC 39075:2024 GQL）向け オフライン・バッチ優先・再開可能グラフ移行＆等価性検証ツールキット

<p>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/Target%20Engine-pggql%201.0.0%2B%20(ISO%20GQL)-007ec6.svg" alt="Target Engine: pggql 1.0.0+ (ISO GQL)"></a>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/PostgreSQL-18%20%7C%2019-336791.svg" alt="PostgreSQL: 18 | 19"></a>
  <a href="https://hub.docker.com/r/rioriost/pggql-tools"><img src="https://img.shields.io/badge/Docker%20Hub-rioriost%2Fpggql--tools-2496ED?logo=docker&logoColor=white" alt="Docker Hub: rioriost/pggql-tools"></a>
  <a href="formal/"><img src="https://img.shields.io/badge/Formal%20Proofs-Lean%204%20%7C%20TLA%2B-2ea44f.svg" alt="Formal Proofs: Lean 4 | TLA+"></a>
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.24%2B-00ADD8?logo=go&logoColor=white" alt="Go: 1.24+"></a>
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

**`pggql-tools`** は、PostgreSQL 18 および 19 向けのネイティブ ISO/IEC 39075:2024（GQL）グラフデータベースエンジン **[`pggql`](https://github.com/rioriost/pggql)**（`pg_gql`）公式のプロパティグラフ移行・高速バルクロード・暗号学的等価性検証 CLI です。**CSV ファイル**、**PostgreSQL リレーショナルテーブル**、**Apache AGE**、**Neo4j 5**、および **Azure Cosmos DB（NoSQL JSON Pointer & Gremlin API）** から、アプリケーション無停止（ゼロダウンタイム）で `pggql` へプロパティグラフを移行します。

### `pggql-tools` が解決する 5 つの技術課題

1. **異種グラフ ID とトポロジの完全な統一（Heterogeneous Identity & Topology Unification）**
   外部のグラフエンジンは、それぞれ互換性のない頂点・エッジ ID（Apache AGE の 64-bit `graphid`、Neo4j の文字列 `elementId` やビジネスキー、Azure Cosmos DB の `(partitionKey, id)` や Gremlin 頂点ドキュメント、リレーショナル DB の複合主キー）を使用しています。`pggql-tools` は `pgt_meta` スキーマ内の決定論的かつ衝突のない `(namespace_id, external_id) -> gql.graphid` マッピング台帳（`pgt_meta.id_map`）を管理し、すべての有向エッジがキャスト事故やキー衝突を起こすことなく正確な内部 `gql.graphid` 端点へ解決されることを保証します。
2. **欠損のない `native_typed_v3` ストレージ格納と数値精度の完全保持（Lossless Storage & Numeric Fidelity）**
   `pggql` は宣言済みスキーマ属性を PostgreSQL のネイティブ型カラムに格納し、動的プロパティをバイナリ `gql.property_map`（`0x12` 32-bit 整数 vs `0x15` 64-bit 整数 / 高精度十進数 `GQL_PROPERTY_EXACT`）に格納します。`pggql-tools` は宣言済み属性と動的プロパティを自動振り分けし、PostgreSQL `int4` の2の補数符号反転非対称性を回避するため `INT32_MIN`（`-2147483648`）を `GQL_PROPERTY_EXACT`（`0x15`）へ自動昇格させるとともに、`DECIMAL` の末尾スケール正規化（`12.30 -> 12.3`）および正確な有効桁数・スケールの往復（Round-Trip）を無劣化で実現します。
3. **省メモリストリーミングと高速バルクロード（Bounded-Memory Streaming & High-Throughput Bulk Loading）**
   素朴なグラフローダーはグラフ全体を RAM に読み込んで OOM を引き起こすか、1行ずつの `INSERT` によって隣接リストを断片化させます。`pggql-tools` は決定論的なキーセットページネーションや継続トークン（Continuation Token）によってヒープ使用量を `O(batch_size + worker_count)` に厳密制限し、PostgreSQL のバイナリ `COPY`（`pgx.CopyFrom`）で `UNLOGGED` / 一時ステージングテーブルへ一括転送し、集合指向の SQL CTE で端点を一括解決したうえで、最後に一度だけ `gql.compact()` を呼び出して圧縮済みの `chunk-v2` 隣接リストを構築します。
4. **クラッシュセーフな再開機能とシャドウグラフによる無停止切り替え（Crash-Safe Resumability & Shadow-Graph Cutover）**
   長時間の移行ジョブは、ネットワーク瞬断やクラウド側のレート制限で中断されることがあります。`pggql-tools` は各バッチのカーソルと SHA-256 ダイジェストをターゲットへの書き込みと同一トランザクションで `pgt_meta.migration_job`（`PLANNED -> LOADING_NODES -> LOADING_EDGES -> COMPACTING -> VERIFYING -> VERIFIED -> PUBLISHED`）に原子的にコミットし、隔離されたシャドウグラフ（`<graph>__mig_<job_id>`）へロードするため、不完全または未検証のデータが本番トラフィックに露出することは一切ありません。
5. **本番公開前の数学的・暗号学的等価性証明（Mathematical & Cryptographic Equivalence Proof Before Cutover）**
   移行したグラフを公開（Publish）する前に、`pggql-tools verify` がソースとターゲットの `pggql` グラフが構造的・暗号学的・意味論的に完全一致することを 3 段階（**Tier 1**: 件数・ラベル分布・次数ヒストグラム・孤立エッジ検査、**Tier 2**: 全件走査による正規化マルチセット SHA-256 ダイジェスト比較、**Tier 3**: 実機の ISO GQL `gql.query` 実行検証）で証明します。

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
| **ターゲット拡張** | **[`pggql`](https://github.com/rioriost/pggql)**（`pg_gql` `1.0.0-rc3+`） | ストレージ形式 `native-typed-v3`（`native_typed_v3`）。`plan` および `load` 実行時の Preflight で自動検証されます |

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
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable" \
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
curl -LO https://github.com/rioriost/pggql-tools/releases/latest/download/pggql-tools_1.0.0-rc3_amd64.deb
sudo apt-get install -y ./pggql-tools_1.0.0-rc3_amd64.deb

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
  -p 5432:5432 \
  rioriost/pggql:latest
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
export PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"

# 1. ソースの検査とターゲット pggql の Preflight 検証を実行し、決定論的な plan.json を出力
pggql-tools plan --config job.yaml --out plan.json

# 2. ノード・エッジのバッチロード、端点解決、および gql.compact() による隣接リスト圧縮を実行
pggql-tools load --plan plan.json --report load-report.json

# 3. pgt_meta.migration_job に記録された進捗状態とコミット済みカーソルを確認
pggql-tools status --plan plan.json

# 4. 3段階等価性検証（Tier 1 構造 + Tier 2 全件 SHA-256 + Tier 3 ISO GQL 実行）を実行
pggql-tools verify --plan plan.json --report verify-report.json

# 5. VERIFIED 状態のグラフを PUBLISHED に昇格
pggql-tools publish --plan plan.json --report publish-report.json

# 6. 公開されたグラフに対して ISO/IEC 39075:2024 GQL クエリを実行
docker exec -i pggql-db psql -U postgres -c "
  SELECT *
  FROM gql.query(
    'social_graph',
    'MATCH (a:Person)-[e:KNOWS]->(b:Person)
     RETURN a.name AS src, b.name AS dst, CAST(e.since AS INT64) AS since
     ORDER BY since'
  ) AS t(src text, dst text, since bigint);
"
```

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

すべての CLI サブコマンドは、機械可読な JSON レポート（`apiVersion: "pggql.tools/v1alpha1"`）を標準出力（および `-o/--out` または `-r/--report` で指定したファイル）に出力します。

| サブコマンド | 役割 | 主なフラグ |
| :--- | :--- | :--- |
| `pggql-tools plan` | ソースのメタデータ検査、ターゲット `pggql` の Preflight 検証、`planHash` と `sourceFingerprint` の算出を行い、決定論的な移行計画ファイルを出力します。 | `-c, --config <file>`（必須）<br>`-o, --out <plan.json>` |
| `pggql-tools load` | ターゲット `pggql` グラフへの段階的バッチ移行（`STAGE_NODES -> FINALIZE_NODES -> STAGE_EDGES -> FINALIZE_GRAPH` および `gql.compact()`）を実行します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools resume` | 中断された移行ジョブを `pgt_meta.migration_job` の最終コミット済みバッチカーソルから再開します（コミット済みバッチは冪等にスキップ）。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools status` | `pgt_meta.migration_job` に記録されたジョブの状態、ストレージスキーマ、最終コミット済みノード・エッジカーソルを表示します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>` |
| `pggql-tools verify` | ソースとターゲット `pggql` グラフの間で Tier 1・Tier 2・Tier 3 の3段階等価性検証を実行し、全項目合格（`PASS`）時に `VERIFIED` へ遷移させます。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools publish` | `VERIFIED` 状態のシャドウグラフを `PUBLISHED` に昇格させ、必要に応じてアプリケーション用 DB ロールへ読み取り権限を付与します。 | `-c, --config <file>` または `-p, --plan <plan.json>`<br>`--job <id>`<br>`--grant-read-role <role>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools version` | バージョン、コミット SHA、ビルド日時、Go バージョン、プラットフォーム、`numericRuleVersion` を JSON 形式で出力します。 | *(なし)* |

### 決定論的終了コード（Exit Codes）

| 終了コード | 定数名 | 意味 |
| :---: | :--- | :--- |
| `0` | `ExitOK` | 正常終了（`verify` の場合は全 Tier が `PASS`）。 |
| `1` | *(Runtime / CLI Error)* | コマンドライン引数エラーまたは予期しない接続エラー。 |
| `2` | `ExitInvalidInput` | 設定不正、スキーマ・型検証エラー、重複ソースキー、未解決の孤立エッジ端点、または計画ハッシュ不一致（Drift）。 |
| `3` | `ExitResumableStop` | 一時的な通信エラーまたは Advisory Lock 競合による停止。`pggql-tools resume` で安全に再開可能です。 |
| `4` | `ExitVerifyFailed` | `pggql-tools verify` で構造・SHA-256 ダイジェスト・GQL 実行結果のいずれかに不一致が検出された（`status: "FAIL"`）。公開はブロックされます。 |
| `5` | `ExitVerifyIncomplete` | `pggql-tools verify` が中断された、または全3段階の検証を完了できなかった（`status: "INCOMPLETE"`）。公開はブロックされます。 |

---

## 🛡️ 3段階等価性検証（3-Tier Equivalence Verification）

`pggql-tools verify` はサンプリング検査に頼らず、以下の 3 段階すべてを実行してソースグラフとターゲット `pggql` グラフの同型性（Graph Isomorphism）を証明します。

| 段階 (Tier) | 検証範囲 | 証明される内容 |
| :--- | :--- | :--- |
| **Tier 1: Structural（構造検証）** | 件数、ラベル分布ヒストグラム、入出次数分布、Compaction 収束状態 | `sourceNodes == targetNodes == mappedNodes`、`sourceEdges == targetEdges`、`_adj_delta == 0`（すべての隣接デルタが `chunk-v2` `_adj_base` に統合済みであること）、ラベル別ノード・エッジ件数分布、および各頂点の `(out_degree, in_degree)` 次数ヒストグラムの完全一致を検証します。 |
| **Tier 2: Canonical SHA-256 Digest（全件暗号学的ダイジェスト）** | 全ノード・全エッジの100%再走査による正規化マルチセット SHA-256 ダイジェスト＆レコード比較 | ソースの全ノード・全エッジを再走査し、`pgt_meta.id_map` で逆引きしたターゲットレコードと1件ずつ比較します。ワイヤタグ分岐デコード（`get_byte(gql.property_scalar_send(val), 0)`）により、型タグ（`0x11..0x15`）、IEEE-754 `-0.0` と `+0.0` の符号ビット、文字列内の `U+0000`、`INT32_MIN`（`-2147483648`）の昇格、`DECIMAL` のスケール保持まで厳密に照合します。 |
| **Tier 3: ISO GQL Behavioral（GQL 実行検証）** | 圧縮済み隣接リスト上の実機 `gql.query` 実行 | `pggql` の GQL 実行エンジンを通じて `MATCH (n) RETURN COUNT(*)` および `MATCH ()-[e]->() RETURN COUNT(*)` などの ISO/IEC 39075:2024 GQL クエリを実際に実行し、B-Tree インデックスや `chunk-v2` 隣接チャンクが期待通りに機能することを検証します。 |

> **なぜ `publish` は未検証グラフの公開を拒否するのか？**: `pggql-tools publish` はデータベースレベルの状態ゲート（`ErrPublishNotVerified`）を強制しており、`pgt_meta.migration_job.state` が `'VERIFIED'` でないジョブの昇格を一切許可しません。これにより、未完了または不一致のあるグラフが本番アプリケーションに公開される事故を構造的に防止します。

---

## ⚙️ 運用・再開（Resume）・セキュリティのベストプラクティス

- **中断されたジョブの再開（`pggql-tools resume`）**:
  各ノード・エッジバッチは、32バイトの `payload_sha256` ダイジェストおよびカーソルとともに単一の PostgreSQL トランザクション内で `pgt_meta.batch_log` と `pgt_meta.migration_job` にコミットされます。ネットワーク瞬断やレート制限で `load` が停止した場合は、以下のコマンドを実行するだけで再開できます。
  ```bash
  pggql-tools resume --plan plan.json
  ```
  `pggql-tools` はセッションレベルの Advisory Lock（`pg_try_advisory_lock`）を取得し、`planHash` と `sourceFingerprint` に変化がないことを確認したうえで、コミット済みバッチ（`skippedNodeBatches` / `skippedEdgeBatches`）を高速スキップして直後の未コミットバッチから再開します。
- **シャドウグラフによる隔離と無停止カットオーバー（`--grant-read-role`）**:
  `load` および `verify` の実行中、一般のアプリケーションロールにはストレージスキーマへのアクセス権限が付与されません。検証完了後に `pggql-tools publish --plan plan.json --grant-read-role <app_role>` を実行することで、ジョブ状態の `PUBLISHED` への遷移とアプリケーションロールへの `GRANT USAGE ON SCHEMA` / `GRANT SELECT ON ALL TABLES` が原子的に行われます。
- **バッチサイズとメモリ上限のチューニング**:
  `job.yaml` の `limits.batchRows`（既定値: `4096`）、`limits.batchBytes`（既定値: `8 MiB`）、`limits.memoryBytes`（既定値: `256 MiB`）でメモリ使用量を制御できます。プロパティが大きい頂点テーブルでは `batchBytes` を `8 MiB〜32 MiB` に保ち、プロパティの小さい大規模エッジテーブルでは `batchRows` を `8192〜16384` に引き上げることで、ヒープ使用量を一定以下に保ちながら `pgx.CopyFrom` のスループットを最大化できます。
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
        Chan["有界バッチチャネル\ncap=2, O(batchRows + batchBytes)"]
    end

    subgraph Writer["3. ターゲット Writer & 台帳 (internal/target/pggql & internal/ledger)"]
        Stage["TEMP / UNLOGGED ステージング\npgx.CopyFrom (_pgt_stage_*)"]
        IDMap["全単射 ID マッピング台帳\npgt_meta.id_map & batch_log"]
        Tables["pggql native-typed-v3 テーブル\n<schema>._ids, .nodes, .edges\ngql.pack_property_map (0x11..0x15)"]
        Compact["隣接リスト Compaction\ngql.compact() -> chunk-v2 _adj_base\n+ ANALYZE"]
        Stage --> IDMap --> Tables --> Compact
    end

    subgraph Verify["4. 3段階検証器 & 公開 (internal/verify)"]
        V["verify.Verifier\nTier 1: 件数・ラベル・次数・_adj_delta=0\nTier 2: 正規化マルチセット SHA-256 ダイジェスト\nTier 3: 実機 ISO GQL gql.query()"]
        Pub["PublishGraph\nState -> PUBLISHED\nGrantReadPrivileges (--grant-read-role)"]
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
│   ├── model/                # 正規化 Key (0x01..0x04)、Value/Scalar (0x11..0x15)、Batch ダイジェスト、識別子・ラベル検証
│   ├── config/               # JobConfig YAML/JSON パーサー、既定値適用、バリデーション、PlanDocument SHA-256 算出
│   ├── source/               # Reader / Iterator インターフェースと 5 種類のソースコネクタ実装:
│   │   ├── csv/              #   - RFC 4180 CSV ストリーミングリーダー（バイトオフセット・行番号カーソル対応）
│   │   ├── postgres/         #   - PostgreSQL リレーショナルリーダー（keyset / repeatable-read snapshot 対応）
│   │   ├── age/              #   - Apache AGE リーダー（独自 agtype パーサー・numeric センチネル処理内蔵）
│   │   ├── neo4j/            #   - Neo4j 5 Bolt v5 リーダー（決定論的キーセットページネーション）
│   │   ├── cosmos/           #   - Azure Cosmos DB リーダー（NoSQL JSON Pointer モード & Gremlin GraphSON モード）
│   │   └── factory/          #   - JobConfig からのコネクタ生成ファクトリ
│   ├── ledger/               # pgt_meta スキーマ管理 (migration_job, id_map, batch_log, verify_result) と UUID 正規化
│   ├── target/pggql/         # Preflight 検査、pgx.CopyFrom バッチ投入、端点解決、gql.compact()、publish 処理
│   ├── pipeline/             # ヒープ上限付きノード・エッジストリーミング実行パイプライン
│   ├── verify/               # Tier 1（構造）、Tier 2（正規化 SHA-256）、Tier 3（実機 ISO GQL）等価性検証器
│   ├── plan/                 # ソース検査＋ターゲット Preflight プランナー
│   ├── job/                  # 各 CLI サブコマンドの実行オーケストレーター
│   └── report/               # 構造化 JSON レポート出力 (apiVersion: pggql.tools/v1alpha1)
├── spec/
│   ├── MIG-01-type-mapping.md # 値ドメイン、ワイヤタグ 0x11..0x15、INT32_MIN 昇格、Decimal スケール保持仕様
│   ├── MIG-02-key-mapping.md  # 正規化キー符号化 (0x01..0x04)、id_map 全単射、エッジ端点参照整合性仕様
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

- **Go**: `1.24+`
- **コンテナランタイム**（PostgreSQL 18 / 19 上の `pggql` に対する E2E テスト用）: [Apple `container`](https://github.com/apple/container) または `docker`
- **Lean 4**（任意、`formal/Migration.lean` の定理証明を検証する場合）: `leanprover/lean4`

### ビルド・単体テスト・静的解析・パッケージング

```bash
# ./bin/pggql-tools バイナリのビルド
make build

# 全 Go ユニットテスト・結合テストの実行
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

### PostgreSQL 18 & 19 および Azure Cosmos DB に対する E2E テスト実行

```bash
# PostgreSQL 18 および PostgreSQL 19 の pggql コンテナを起動
docker run -d --name pggql-pg18 -e POSTGRES_PASSWORD=postgres -p 5432:5432 rioriost/pggql:pg18
docker run -d --name pggql-pg19 -e POSTGRES_PASSWORD=postgres -p 5433:5432 rioriost/pggql:pg19

# 実機ターゲットに対してテストスイートを実行
export PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
go test -v ./...

# 任意: Bicep を用いて Azure Cosmos DB (NoSQL + Gremlin) 検証環境をデプロイ
az deployment group create \
  --resource-group <your-rg> \
  --template-file infra/main.bicep \
  --parameters principalId="$(az ad signed-in-user show --query id -o tsv)"
```

---

## 📐 形式仕様と機械検証済み証明（Lean 4 & TLA+）

`pggql-tools` のデータ整合性に関する中核契約は `spec/MIG-01..04.md` に定義され、**Lean 4**（[`formal/Migration.lean`](formal/Migration.lean)、`sorry` ゼロ）および **TLA+**（[`formal/tla/Recovery.tla`](formal/tla/Recovery.tla)）によって機械検証されています。

| 仕様書 / 検証コード | 定理・不変条件 | 機械検証された性質 |
| :--- | :--- | :--- |
| [`spec/MIG-01-type-mapping.md`](spec/MIG-01-type-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T1**: `unpack_pack_id`<br>**T2**: `pack_int32Min_promotes_to_decimal` | すべての `Scalar`（`bool`, `int32`, `float64Bits`, `utf8`, `decimal`）が `native-typed-v3` のワイヤタグ `0x11..0x15` を介して無劣化で往復変換され、`-2147483648`（`INT32_MIN`）が `scale = 0` の `GQL_PROPERTY_EXACT`（`0x15`）へ決定論的に昇格されることを証明。 |
| [`spec/MIG-02-key-mapping.md`](spec/MIG-02-key-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T3**: `decodeKey_encodeKey` & `encodeKey_injective`<br>**T4**: `IdMap.toDst_injective`<br>**T5**: `mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id`, `mapEdge_injective` | タグ接頭辞（`0x01..0x04`）と長さ接頭辞を持つ正規化キーが異なる型や複合キー境界で決して衝突しないこと、`IdMap` が全単射であること、エッジ変換が端点準同型性と多重辺・自己ループを保持することを証明。 |
| [`spec/MIG-03-recovery.md`](spec/MIG-03-recovery.md)<br>[`formal/Migration.lean`](formal/Migration.lean)<br>[`formal/tla/Recovery.tla`](formal/tla/Recovery.tla) | **T6**: `applyBatch_idempotent`<br>**TLA+ Safety**: `NoDuplicateNodes`, `NoDanglingEdges`, `NoUncompactedDeltaOnVerify`, `PublishedImpliesVerified` | クラッシュや ACK 消失後のバッチ再適用が完全に冪等（`applyBatch (applyBatch st b) b = applyBatch st b`）であり、未圧縮の `_adj_delta` や未検証の Epoch を持つグラフが `VERIFIED` や `PUBLISHED` に到達しないことを検証。 |
| [`spec/MIG-04-equivalence.md`](spec/MIG-04-equivalence.md) | 3段階グラフ同型性検証仕様 | 頂点・エッジ全単射 $\phi_V, \phi_E$、タグ分岐 SQL スカラー抽出式、全件 SHA-256 マルチセット比較、および ISO GQL クエリ実行等価性を定義。 |

---

## 🏗️ 大規模本番想定検証（`tiny` – `P3`: ルートあたり最大 5.6億レコード）

`pggql-tools` は、決定論的サプライチェーン・グラフ（`seed = 20260829`、頂点9ラベル・エッジ9タイプ、`native-typed-v3` の全5種ワイヤタグ `0x11..0x15` を網羅）を用いた **5段階のデータ規模（`tiny` / `P0` / `P1` / `P2` / `P3`）× 全7種のソース環境（`csv`, `postgres`, `age` 1.7, `neo4j44` 4.4.48, `neo4j526` 5.26.30, `cosmos` NoSQL, `gremlin` Cosmos Gremlin）× 全2種のターゲット環境（PostgreSQL 18 / 19 上の `pggql`）** の全組み合わせ、ならびに移行途中の障害注入からの再開検証（`F1`: 進捗40%以上での `SIGKILL`、`F2`: ターゲット PostgreSQL 切断・再起動、`F3`: ソース Neo4j コンテナ再起動、`F4`: Cosmos DB HTTP `429` レート制限バックオフ）において完全一致（PASS）を実証しています。

| Wave | スケール | 頂点数 | エッジ数 | ルートあたり総レコード数 | 検証結果 | 重複 V/E | 正規化レンジ Merkle `RootSHA256` | 証跡サマリ |
| :--- | :--- | ---: | ---: | ---: | :---: | :---: | :--- | :--- |
| **Wave 0**（ローカル） | `tiny` | 160 | 400 | 560 | `9 / 9 PASS` | `0 / 0` | `c92843d7a764aeeb...` | [`results/wave0/SUMMARY.md`](production-simulation/results/wave0/SUMMARY.md) |
| **Wave 1**（Azure） | `tiny` + `P0` | 100,000 | 358,000 | 458,000 | `34 / 34 PASS` | `0 / 0` | `3a31d020a4ec2d94...` | [`results/wave1/SUMMARY.md`](production-simulation/results/wave1/SUMMARY.md) |
| **Wave 2**（Azure） | `P1` | 1,600,000 | 4,000,000 | 5,600,000 | `20 / 20 PASS` | `0 / 0` | `04f9889aa4d902fa...` | [`results/wave2/SUMMARY.md`](production-simulation/results/wave2/SUMMARY.md) |
| **Wave 3**（Azure） | `P2` | 16,000,000 | 40,000,000 | 56,000,000 | `20 / 20 PASS` | `0 / 0` | `e4e3b00b99028ebc...` | [`results/wave3/SUMMARY.md`](production-simulation/results/wave3/SUMMARY.md) |
| **Wave 4**（Azure） | `P3` | 160,000,000 | 400,000,000 | 560,000,000（59.2億属性） | `20 / 20 PASS` | `0 / 0` | `3126f35c646a8e38...` | [`results/wave4/SUMMARY.md`](production-simulation/results/wave4/SUMMARY.md) |

マルチリージョン Azure Bicep 検証基盤、障害注入スクリプト、およびリソース完全削除レシートの詳細は [`production-simulation/README.md`](production-simulation/README.md) を参照してください。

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
