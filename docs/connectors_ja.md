# pggql-tools ソースコネクタ・リファレンス

[English](connectors_en.md) | **日本語** | [README](../README.ja.md)

本ドキュメントでは、**pggql-tools** が備える全5種類のソースコネクタ（`csv`、`postgres`、`age`、`neo4j`、`cosmos`）の技術仕様と設定リファレンス、および全コネクタ共通の **正規化型変換＆数値正規化ルール（`MIG-01`）** と **正規化ソースキー符号化（`MIG-02`）** を解説します。

---

## 目次

1. [コネクタアーキテクチャ概要](#1-コネクタアーキテクチャ概要)
2. [コネクタ 1: CSV (`kind: csv`)](#2-コネクタ-1-csv-kind-csv)
3. [コネクタ 2: PostgreSQL リレーショナル (`kind: postgres`)](#3-コネクタ-2-postgresql-リレーショナル-kind-postgres)
4. [コネクタ 3: Apache AGE (`kind: age`)](#4-コネクタ-3-apache-age-kind-age)
5. [コネクタ 4: Neo4j 4.4 & 5.x (`kind: neo4j`)](#5-コネクタ-4-neo4j-44--5x-kind-neo4j)
6. [コネクタ 5: Azure Cosmos DB (`kind: cosmos`)](#6-コネクタ-5-azure-cosmos-db-kind-cosmos)
   - [モード A: NoSQL ドキュメント + RFC 6901 JSON Pointer モード (`mode: nosql`)](#モード-a-nosql-ドキュメント--rfc-6901-json-pointer-モード-mode-nosql)
   - [モード B: Cosmos DB Gremlin グラフモード (`mode: gremlin`)](#モード-b-cosmos-db-gremlin-グラフモード-mode-gremlin)
   - [Cosmos DB の認証](#cosmos-db-の認証)
7. [正規化型変換＆数値正規化ルール (`MIG-01`)](#7-正規化型変換数値正規化ルール-mig-01)
8. [正規化ソースキー符号化と全単射 (`MIG-02`)](#8-正規化ソースキー符号化と全単射-mig-02)

---

## 1. コネクタアーキテクチャ概要

`internal/source/*` 配下のすべてのソースコネクタは、共通の `source.Reader`（`SourceReader`）インターフェース（`internal/source/source.go`）を実装しています。

- **`Inspect(ctx)`**: 決定論的な `SourceFingerprint` の算出、総ノード数・総エッジ数の推定、およびレジューム対応可否（`SupportsResume: true`）の報告を行います。
- **`OpenNodes(ctx, cursor)`**: 永続化された JSON カーソルトークン（`pgt_meta.migration_job.last_node_cursor`）の直後から読み出しを開始する決定論的な `NodeIterator` を開きます。
- **`OpenEdges(ctx, cursor)`**: 永続化された JSON カーソルトークン（`pgt_meta.migration_job.last_edge_cursor`）の直後から読み出しを開始する決定論的な `EdgeIterator` を開きます。

| ソース種別 (`kind`) | パッケージ | ドライバ／通信方式 | レジューム用カーソル＆並列パーティション機構 |
| :--- | :--- | :--- | :--- |
| **`csv`** | `internal/source/csv` | ローカル UTF-8 CSV ストリーミング (`encoding/csv`) | ファイル番号と行位置 |
| **`postgres`** | `internal/source/postgres` | `pgx/v5` (`REPEATABLE READ READ ONLY`) | 単一列キーまたは行位置 |
| **`age`** | `internal/source/age` | `pgx/v5` (`ag_catalog` 検査＋実テーブル直接走査) | 64ビット `graphid` 範囲並列スライス + キーセットページネーション (`WHERE id::text::int8 > $1`) |
| **`neo4j`** | `internal/source/neo4j` | `neo4j-go-driver/v6` (Bolt v4.4 & v5 `bolt://`, `neo4j+s://`) | プロパティキーまたは内部 ID |
| **`cosmos`** | `internal/source/cosmos` | `azcosmos` + `azidentity` (NoSQL & Gremlin デュアルモード) | マルチコンテナ物理 `PartitionKeyRanges` ラウンドロビン並列ユニット + `ContinuationToken` & キーセットカーソル |

`plan` の前に `PGGQL_TARGET_DSN` と各例で参照する移行元の環境変数を設定します。データセット名とスナップショット識別子を実際の値に置き換え、検証が終わるまで移行元の内容を固定してください。

## 2. コネクタ 1: CSV (`kind: csv`)

CSV は UTF-8 のヘッダーを用い、ファイル内の行順に読み取ります。

### 主な機能

1. **ヘッダーベースのカラムマッピングと検証**:
   - 先頭カラムの UTF-8 BOM（`\uFEFF`）を自動的に除去します。
   - 重複した列名はエラーになります。
   - 辺の端点は `fromColumn` と `toColumn`、頂点のラベルは `labelsColumn` と `labelsSeparator` で指定します。
2. **決定論的なカーソル再開**:
   - バッチコミットごとに `{"mappingIndex": <int>, "rowNumber": <int64>}` を `pgt_meta.migration_job` に永続化します。
   - `pggql-tools resume` 実行時には、完了済みの CSV ファイル（`mappingIndex`）をスキップし、コミット済みの `rowNumber` まで高速にシークしてから未コミット行のみを送出します。
3. **明示的な型変換（Type Coercion）**:
   - 空欄、`NULL`、`nullValue` の値はプロパティから除外します。日付や JSON テキストは `string` として読み取るか、事前に変換してください。

### サポートされる CSV 属性型一覧

| `job.yaml` の `type` | 型変換・バリデーション規則 (`internal/source/csv/reader.go`) | ターゲット `pggql` ワイヤタグ |
| :--- | :--- | :--- |
| `string` / `text` / `""` | UTF-8 妥当性を検証。埋め込み `U+0000`（NUL 文字）も保持します。 | `0x14` (`GQL_PROPERTY_STRING`) |
| `int` / `int64` / `integer` / `bigint` | 10進符号付き64ビット整数として解析（`strconv.ParseInt(raw, 10, 64)`）。`[-2147483647, +2147483647]` は `0x12`、`-2147483648`（`INT32_MIN`）および32ビット範囲外は `0x15`（`scale = 0`）へ昇格します。 | `0x12` (`GQL_PROPERTY_INT`) または `0x15` (`GQL_PROPERTY_EXACT`) |
| `float` / `float64` / `double` | IEEE-754 binary64 として解析（`strconv.ParseFloat(raw, 64)`）。`NaN` および `±Infinity` を拒否し、`-0.0` と `+0.0` の符号ビットを区別します。 | `0x13` (`GQL_PROPERTY_FLOAT`) |
| `decimal` / `numeric` | 固定小数点数として解析（`model.ParseDecimal`）。末尾のゼロ（例: `"125.5000"` の `scale = 4`）を完全に保持します。 | `0x15` (`GQL_PROPERTY_EXACT`) |
| `bool` / `boolean` | `strconv.ParseBool`（例 `true`、`false`、`1`、`0`） | `0x11` |

### `job.yaml` 設定例 (`kind: csv`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  csv:
    delimiter: ","
    nodes:
      - scope: "accounts"
        path: ./datasets/finbench/accounts.csv
        keyColumn: account_id
        labels: ["Account"]
        labelsColumn: extra_labels
        labelsSeparator: ";"
        properties:
          owner_name:
            column: "owner_name"
            type: "string"
          tier_code:
            column: "tier_code"
            type: "int64"
          balance:
            column: "balance"
            type: "decimal"
          risk_score:
            column: "risk_score"
            type: "float64"
          is_blocked:
            column: "is_blocked"
            type: "bool"
    edges:
      - scope: "transfers"
        path: ./datasets/finbench/transfers.csv
        keyColumn: transfer_id
        label: "TRANSFERRED_TO"
        fromScope: "accounts"
        fromColumn: from_account_id
        toScope: "accounts"
        toColumn: to_account_id
        directed: true
        properties:
          amount:
            column: "amount"
            type: "decimal"
          tx_time:
            column: "tx_time"
            type: string
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "finbench"
mapping:
  labels: deduplicate
limits:
  batchRows: 10000
  batchBytes: 33554432
```

---

## 3. コネクタ 2: PostgreSQL リレーショナル (`kind: postgres`)

内容が固定されたデータセットに対して読み取り専用のクエリを使用します。

### 主な機能

1. 読み取り専用の REPEATABLE READ トランザクションを使用します。中断後の再開時は新しいトランザクションを開始します。
2. 各マッピングで指定する `keyColumn` は1列です。複合キーは SQL で一意かつ安定した単一の値に変換し、辺の端点にも同じ表現を使います。
3. **ロスレスな `pgtype.Numeric` 変換 (`formatPgNumeric`)**:
   - PostgreSQL の `NUMERIC` 型（`pgtype.Numeric`）を `Int * 10^Exp` 表現から直接10進文字列へ復元し、`model.ParseDecimal` によって末尾のゼロを含む小数点以下桁数（scale）を完全に保持します。`NUMERIC 'NaN'` は `ERR_NONFINITE_FLOAT` として確実に拒否します。

### `job.yaml` 設定例 (`kind: postgres`)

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
  graph: "crm_graph"
```

---

## 4. コネクタ 3: Apache AGE (`kind: age`)

Apache AGE コネクタ（`internal/source/age/reader.go`）は、ソース側の遅い openCypher パーサーを介さず、`ag_catalog` の検査と内部バッキングテーブルへの直接リレーショナルスキャンによって Apache AGE グラフを高速に `pggql` `native-typed-v3` へ移行します。

### 主な機能

1. **`ag_catalog.ag_graph` および `ag_catalog.ag_label` の直接カタログ検査**:
   - `ag_catalog.ag_graph` と `ag_catalog.ag_label` を直接照会し、対象グラフ内のすべての頂点ラベル（`kind = 'v'`）およびエッジラベル（`kind = 'e'`）の物理テーブルを検出します。
     ```sql
     SELECT l.name, l.id, l.kind, l.relation::pg_catalog.text
     FROM ag_catalog.ag_label l
     JOIN ag_catalog.ag_graph g ON l.graph = g.graphid
     WHERE g.name = $1
     ORDER BY l.id ASC;
     ```
   - ユーザー定義ラベルの実テーブルが存在する場合は親テーブル `_ag_label_vertex` / `_ag_label_edge` を自動スキップし、基底テーブルのみにデータが存在する場合は `_ag_label_vertex` / `_ag_label_edge` をフォールバックとして読み取ります。
   - 上位16ビットに埋め込まれたラベル ID（`extractGraphIDLabelID(rawID) = int32(uint64(rawID) >> 48)`）を解決できるよう `labelByID` マップを構築します。
2. **バッキングテーブルの直接読み取り (`ONLY <relation>`) と 64ビット `graphid` 順序保持**:
   - PostgreSQL のテーブル継承による重複読み取りを防ぐため、`FROM ONLY <relation>` を使用します。
   - 64ビット `graphid`（`id::pg_catalog.text::pg_catalog.int8`）の昇順キーセットページネーションにより、高速かつ決定論的に読み出します。
     ```sql
     -- 頂点テーブルの抽出
     SELECT id::pg_catalog.text::pg_catalog.int8, properties::pg_catalog.text
     FROM ONLY "my_graph"."Person"
     WHERE id::pg_catalog.text::pg_catalog.int8 > $1
     ORDER BY id::pg_catalog.text::pg_catalog.int8 ASC
     LIMIT $2;

     -- エッジテーブルの抽出
     SELECT id::pg_catalog.text::pg_catalog.int8,
            start_id::pg_catalog.text::pg_catalog.int8,
            end_id::pg_catalog.text::pg_catalog.int8,
            properties::pg_catalog.text
     FROM ONLY "my_graph"."KNOWS"
     WHERE id::pg_catalog.text::pg_catalog.int8 > $1
     ORDER BY id::pg_catalog.text::pg_catalog.int8 ASC
     LIMIT $2;
     ```
   - すべての AGE 64ビット `graphid` は `NewInt64Key(KindNode, "age", rawID)`（`KeyTypeInt64 = 0x01`）へ符号化され、エッジの `start_id` / `end_id` が `pgt_meta.id_map` 上で正確に解決されます。
3. **`agtype` 属性のデコード (`DecodeAgtypeProperties` & `normalizeAgtypeToJSON`)**:
   - Apache AGE の `agtype` テキスト表現（例: `{"balance": 1250.7500::numeric, "tag": "vip"}::vertex`）を文字列リテラル・エスケープを考慮しながら解析します。
   - `normalizeAgtypeToJSON` は `<数値>::numeric` をセンチネルオブジェクト `{"$agtype_numeric":"<数値>"}` に変換し、`::vertex`、`::edge`、`::path` サフィックスを除去します。
   - `$agtype_numeric` は `model.ParseDecimal` によって小数点以下桁数（scale）を維持したまま `ValDecimal`（`GQL_PROPERTY_EXACT` `0x15`）へ変換されます。

### `job.yaml` 設定例 (`kind: age`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: age
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  dsnEnv: PGGQL_SOURCE_DSN
  age:
    graphName: social_network
    fetchRows: 5000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "social_network"
mapping:
  labels: deduplicate
```

---

## 5. コネクタ 4: Neo4j 4.4 & 5.x (`kind: neo4j`)

Neo4j コネクタ（`internal/source/neo4j/reader.go`）は、公式 Neo4j Go Driver（`github.com/neo4j/neo4j-go-driver/v6`）を用いて **Neo4j 4.4+** および **Neo4j 5.x**（Community / Enterprise）へ Bolt v4.4 / v5 プロトコル（`bolt://`、`bolt+s://`、`neo4j://`、`neo4j+s://`）で接続します。

### 主な機能

1. **Bolt v4.4 / v5 読み取り専用セッション**:
   - 指定された `database`（省略時は `"neo4j"`）に対して `neo4j.AccessModeRead` セッションを開きます。
   - Bolt の URI は `NEO4J_URI`、認証情報は `NEO4J_AUTH` に設定します。
2. **決定論的キーセットページネーションとラベル別並列スライス**:
   - 安定したキーを使い、内部 ID を利用する場合はデータセットを固定してください。
3. **マルチラベル頂点と有向リレーションシップの抽出**:
   - 頂点の全ラベル `labels(n)`（1〜16個、`model.NormalizeNodeLabels` により辞書順ソート）と `properties(n)` を抽出します。
   - 有向リレーションシップ `MATCH (s)-[r]->(t)` のタイプ `type(r)`、両端点、および `properties(r)` を抽出します。
   - 未対応の値は事前にスカラー値へ変換してください。

### `job.yaml` 設定例 (`kind: neo4j`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: neo4j
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  uriEnv: NEO4J_URI
  authEnv: NEO4J_AUTH
  database: neo4j
  neo4j:
    fetchRows: 5000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "neo4j_migrated"
mapping:
  labels: deduplicate
```

---

## 6. コネクタ 5: Azure Cosmos DB (`kind: cosmos`)

Azure Cosmos DB コネクタ（`internal/source/cosmos/reader.go`）は、Azure SDK for Go（`github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos` および `sdk/azidentity`）上に構築されたデュアルモード・高スループット抽出器です。以下の2つの動作モードをサポートしています。

- **モード A: NoSQL ドキュメント + RFC 6901 JSON Pointer モード (`mode: nosql`)**
- **モード B: Cosmos DB Gremlin グラフモード (`mode: gremlin`)**

---

### モード A: NoSQL ドキュメント + RFC 6901 JSON Pointer モード (`mode: nosql`)

NoSQL モードでは、1つ以上の Cosmos DB コンテナに格納された任意の階層構造 JSON ドキュメントから、**RFC 6901 JSON Pointer** を用いて頂点キー、ラベル、端点、ネスト属性を抽出します。

#### 1. Gateway 互換クロスパーティション射影と `ContinuationToken` ページネーション (`cosmosOpenPage` / `stripOrderBy`)

読み取り時に `ORDER BY` を除去し、走査単位ごとに継続トークンと読み取り済み件数を記録します。再開時はコンテナと文書の順序を維持してください。

#### 2. RFC 6901 JSON Pointer によるネスト属性抽出 (`ExtractJSONPointer`)

- すべての JSON Pointer は `/` で始まります（例: `/meta/key`、`/profile/tier`、`/address/city`、`/items/0/sku`）。
- RFC 6901 のエスケープ解除規則に従い、`~1` $\to$ `/`、`~0` $\to$ `~` の順で正確に展開します（`unescapeJSONPointerToken`）。
- ネストされた JSON オブジェクト（`map[string]any`）および 0 始まりの配列インデックス（`[]any`）のトラバースに対応しています。
- 個々のプロパティは `properties.<name>.pointer` で指定します。

#### `job.yaml` 設定例 (`kind: cosmos`、モード A: `nosql`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    mode: "nosql"                     # モード A: NoSQL ドキュメント + JSON Pointer モード
    pageSize: 1000
    nodes:
      - scope: "entities"
        container: "vertices"
        keyPointer: "/meta/key"
        labelsPointer: "/meta/labels"
        query: SELECT * FROM c WHERE IS_DEFINED(c.meta.key)
        properties:
          name:
            pointer: "/payload/name"
            type: "string"
          tier:
            pointer: "/profile/tier"
            type: "string"
          city:
            pointer: "/address/city"
            type: "string"
          min_i32:
            pointer: "/payload/min_i32"
            type: "int64"
          salary:
            pointer: "/payload/salary"
            type: "decimal"
    edges:
      - scope: "relations"
        container: edges
        query: SELECT * FROM c
        keyPointer: "/id"
        labelPointer: "/rel/label"
        fromScope: "entities"
        fromPointer: "/rel/from"
        toScope: "entities"
        toPointer: "/rel/to"
        directed: true
        properties:
          role:
            pointer: "/props/role"
            type: "string"
          since:
            pointer: "/props/since"
            type: "int64"
          allocation:
            pointer: "/props/allocation"
            type: "decimal"
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "cosmos_nosql_graph"
mapping:
  labels: deduplicate
```

---

### モード B: Cosmos DB Gremlin グラフモード (`mode: gremlin`)

Azure Cosmos DB for Apache Gremlin は、内部的には標準の Cosmos DB コンテナ内に頂点ドキュメントとエッジドキュメントを JSON として格納しています。しかし、Gremlin WebSocket エンドポイント（`wss://...:443/`）経由で大規模グラフを読み出すと、TinkerPop GraphSON シリアライズと WebSocket セッションのボトルネックにより RU スループットが大きく制限されます。

**モード B（`mode: gremlin`）は、Gremlin WebSocket サーバーをバイパスし、NoSQL SDK から直接 Gremlin 内部ドキュメントを読み取ることで、Cosmos DB 本来のフル RU スループットで移行を実行します。**

#### 1. Gremlin 頂点ドキュメントの構造とアンラップ (`ParseGremlinNodeDocument`)

Cosmos DB Gremlin の頂点ドキュメントは以下の内部形式で保存されています。

```json
{
  "id": "v-person-101",
  "label": "Person",
  "partitionKey": "entity",
  "properties": {
    "name": [{ "id": "prop-1", "value": "Alice" }],
    "min_i32": [{ "id": "prop-2", "value": -2147483648 }],
    "salary": [{ "id": "prop-3", "value": "125000.5000" }]
  }
}
```

- `IsGremlinEdgeDocument(doc)` が `false`（`_isEdge: true` が存在しない）のドキュメントを頂点として処理します。
- `unwrapGremlinVertexProperty` が Gremlin 特有の単一値配列 `[{"id": "...", "value": <val>}]` から `<val>` を直接取り出します。
- `id` を `NewUTF8Key(KindNode, scope, id)` に、`label`（および任意の `labels`）を `NodeRecord.Labels` にマッピングします。

#### 2. Gremlin エッジドキュメントの構造とアンラップ (`ParseGremlinEdgeDocument`)

Cosmos DB Gremlin のエッジドキュメントは同一コンテナ内に `_isEdge: true` 付きで保存されています。

```json
{
  "id": "e-knows-1",
  "label": "KNOWS",
  "_isEdge": true,
  "_vertexId": "v-person-101",
  "_vertexLabel": "Person",
  "_sink": "v-person-102",
  "_sinkLabel": "Person",
  "partitionKey": "entity",
  "properties": {
    "since": 2020,
    "weight": "0.7500"
  }
}
```

- `IsGremlinEdgeDocument(doc)` は `_isEdge == true`（または `_sink` と `_vertexId` の存在）によってエッジドキュメントを識別します。
- `_vertexId` を始点 `SrcKey`、`_sink` を終点 `DstKey`、`label` をエッジラベルにマッピングし、`unwrapGremlinEdgeProperty` で属性を展開します。

#### `job.yaml` 設定例 (`kind: cosmos`、モード B: `gremlin`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    mode: gremlin
    gremlin:
      container: gremlin
      partitionKeyProperty: partitionKey
      propertyTypes: {salary: decimal, weight: decimal, allocation: decimal}
    pageSize: 1000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "cosmos_gremlin_graph"
mapping:
  labels: deduplicate
```

---

### Cosmos DB の認証

Cosmos DB の読み取りに使う認証方式を選びます。

1. **パスワードレス Microsoft Entra ID データプレーン RBAC（本番推奨）**:
   - DefaultAzureCredential を使うには `source.authEnv` を省略し、`COSMOS_KEY` と `AZURE_COSMOS_KEY` を未設定にします。
   - `azidentity.NewDefaultAzureCredential(nil)` を使用し、Azure CLI（`az login`）、マネージド ID、Workload Identity Federation、環境変数クレデンシャルに対応します。
   - **`disableLocalAuth: true`**（ローカルマスターキー無効化）および **Network Security Perimeter（NSP）** で保護されたセキュアな Cosmos DB アカウント向けに設計されています。
   - 実行プリンシパルに **Cosmos DB Built-in Data Reader** ロール定義（`00000000-0000-0000-0000-000000000001`）または **Cosmos DB Built-in Data Contributor**（`00000000-0000-0000-0000-000000000002`）が割り当てられている必要があります（`infra/modules/cosmos-data.bicep`）。
2. **アカウントキー**
   - キーを格納した環境変数名（例 `COSMOS_KEY`）を `source.authEnv` に指定します。

---

## 7. 正規化型変換＆数値正規化ルール (`MIG-01`)

全5種類のコネクタは、抽出した属性値を正規化された `model.Value` ドメイン（`internal/model/model.go`）へ変換した上で、`pggql` `native-typed-v3` の `gql.property_scalar` ワイヤタグ（`0x11..0x15`）へパックします。

### ワイヤタグ対応表

| `model.ValueKind` | `pggql` ワイヤタグ (`native-typed-v3`) | SQL パック式 (`internal/target/pggql/writer.go`) | 検証時のアンパック式 (`internal/verify/verifier.go`) |
| :--- | :--- | :--- | :--- |
| **`ValBool`** | `0x11` (`GQL_PROPERTY_BOOL`, 10進 `17`) | `gql.pack_property_scalar(val::boolean)` | `gql.unpack_property_scalar_text(u.val)` (`"true"` / `"false"`) |
| **`[-2147483647, +2147483647]` の `ValInt64`** | `0x12` (`GQL_PROPERTY_INT`, 10進 `18`) | `gql.pack_property_scalar(val::bigint)` | `gql.unpack_property_numeric_text(u.val)` |
| **`ValFloat64`** (有限 IEEE-754) | `0x13` (`GQL_PROPERTY_FLOAT`, 10進 `19`) | `gql.pack_property_scalar(val::double precision)` | `gql.unpack_property_numeric_text(u.val)` (`-0.0` と `+0.0` を区別) |
| **`ValString`** (有効な UTF-8) | `0x14` (`GQL_PROPERTY_STRING`, 10進 `20`) | `gql.pack_property_scalar(val::text)` | `gql.unpack_property_scalar_text(u.val)` (埋め込み `U+0000` を保持) |
| **`ValDecimal`** および **範囲外 `ValInt64`** | `0x15` (`GQL_PROPERTY_EXACT`, 10進 `21`) | `gql.pack_property_scalar(val::numeric)` / `gql.pack_property_scalar(val::bigint)` | `gql.unpack_property_numeric_text(u.val)` + `scale(gql.unpack_property_numeric(u.val))` |

### 重要ルール 1: `INT32_MIN` (`-2147483648`) の `GQL_PROPERTY_EXACT` (`0x15`) への昇格

`pggql` の C ストレージエンジン（`src/record.c`）では、コンパクト32ビット整数（`GQL_PROPERTY_INT`、タグ `0x12`）に格納される範囲が対称区間 `[-2147483647, +2147483647]`（`-INT32_MAX .. +INT32_MAX`）と定義されています。

- そのため、**`-2147483648`（`INT32_MIN`、`-2^31`）は `0x12`（`GQL_PROPERTY_INT`）には格納されません**。
- `gql.pack_property_scalar((-2147483648)::bigint)` は `-2147483648` を `scale = 0` の **`0x15`（`GQL_PROPERTY_EXACT`）** に昇格させます。
- `model.Value.WriteCanonicalDigest` および `formal/Migration.lean`（定理 `pack_int32Min_promotes_to_decimal`）はこの境界規則（`numericRuleVersion: "rc3-numeric-v1"`）を厳密にモデル化しており、`-2147483648` を含むデータのソース・ターゲット間 SHA-256 ダイジェストが1ビットの狂いもなく一致することを保証します。

### 重要ルール 2: `DECIMAL` の末尾ゼロ・スケール保持 (`ParseDecimal` / `DecimalNormalizedText`)

金融取引や科学計算の10進固定小数点数（例: `12345678901234567890.1250` や `0.0000`）を移行する際:

- `model.ParseDecimal` は `float64` を一切経由せず、10進文字列から直接 `(Coefficient *big.Int, Scale int32, Text string)` を構築します。
- 小数点以下の末尾ゼロ（`"12345678901234567890.1250"` や `"0.0000"` における `Scale = 4`）は `DecimalValue.Scale` および `DecimalValue.DecimalNormalizedText()` に保持されます。
- `verify` 実行時には `gql.unpack_property_numeric_text(u.val)` と `scale(gql.unpack_property_numeric(u.val))` の双方を取得するため、`12.50`（`scale = 2`）と `12.5000`（`scale = 4`）の違いまで厳密に検証されます。

---

## 8. 正規化ソースキー符号化と全単射 (`MIG-02`)

頂点キーは `pgt_meta.id_map`、辺キーは `pgt_meta.edge_map` に格納します。`Key.CanonicalBytes()` の形式を示します。

```text
version (0x01) | kind (1 byte) | scope length (uint16 BE) | scope (UTF-8) | key type (1 byte) | payload
```

- `0x01`（int64）と `0x03`（AGE graphid）はビッグエンディアンの8バイト値です。
- `0x02`（UTF-8）は4バイトの長さの後に文字列のバイト列を格納します。値が同じでもキーの型やスコープが異なれば区別されます。
