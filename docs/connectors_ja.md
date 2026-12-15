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
   - [認証方式: Entra ID RBAC (`default_azure_credential`) とマスターキー (`key_env`)](#認証方式-entra-id-rbac-default_azure_credential-とマスターキー-key_env)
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
| **`csv`** | `internal/source/csv` | ローカル UTF-8 CSV ストリーミング (`encoding/csv`) | ファイル単位並列ユニット読み取り + `{"mappingIndex": i, "rowNumber": r}` カーソル |
| **`postgres`** | `internal/source/postgres` | `pgx/v5` (`REPEATABLE READ READ ONLY`) | 主キー範囲並列スライス (`pk_range`) + キーセットページネーション (`WHERE (pk) > ($1) ORDER BY pk ASC LIMIT $2`) |
| **`age`** | `internal/source/age` | `pgx/v5` (`ag_catalog` 検査＋実テーブル直接走査) | 64ビット `graphid` 範囲並列スライス + キーセットページネーション (`WHERE id::text::int8 > $1`) |
| **`neo4j`** | `internal/source/neo4j` | `neo4j-go-driver/v5` (Bolt v4.4 & v5 `bolt://`, `neo4j+s://`) | ラベル別インデックス並列スライス (`id_prefix`) + Cypher カーソル (`elementId(n) > $after` / `id(n) > $last_id`) |
| **`cosmos`** | `internal/source/cosmos` | `azcosmos` + `azidentity` (NoSQL & Gremlin デュアルモード) | マルチコンテナ物理 `PartitionKeyRanges` ラウンドロビン並列ユニット + `ContinuationToken` & キーセットカーソル |

---

## 2. コネクタ 1: CSV (`kind: csv`)

CSV コネクタ（`internal/source/csv/reader.go`）は、ヘッダー名に基づくカラムマッピング、決定論的な行位置カーソル再開、および明示的な型変換（Type Coercion）によってローカルの UTF-8 CSV ファイル群を取り込みます。

### 主な機能

1. **ヘッダーベースのカラムマッピングと検証**:
   - 先頭カラムの UTF-8 BOM（`\uFEFF`）を自動的に除去します。
   - データ行を読み込む前に、空のヘッダー名や重複したヘッダー名を検出してエラーを返します。
   - カラム番号ではなくヘッダー名によって主キー列、端点列（`srcColumns`、`dstColumns`）、動的マルチラベル列（`labelColumn` + `labelDelimiter`）、および属性列を安全に解決します。
2. **決定論的なカーソル再開**:
   - バッチコミットごとに `{"mappingIndex": <int>, "rowNumber": <int64>}` を `pgt_meta.migration_job` に永続化します。
   - `pggql-tools resume` 実行時には、完了済みの CSV ファイル（`mappingIndex`）をスキップし、コミット済みの `rowNumber` まで高速にシークしてから未コミット行のみを送出します。
3. **明示的な型変換（Type Coercion）**:
   - CSV 上のテキスト値を、`string`、`int` / `int64`、`float` / `float64`、`decimal` / `numeric`、`bool`、`date`、`datetime`、`json` の各指定型へ厳密に変換します。
   - 空文字列のセルは `NULL` として扱われ、`mapping.rejectNulls: false` の場合は属性マップから省略されます（スパース属性セマンティクス）。

### サポートされる CSV 属性型一覧

| `job.yaml` の `type` | 型変換・バリデーション規則 (`internal/source/csv/reader.go`) | ターゲット `pggql` ワイヤタグ |
| :--- | :--- | :--- |
| `string` / `text` / `""` | UTF-8 妥当性を検証。埋め込み `U+0000`（NUL 文字）も保持します。 | `0x14` (`GQL_PROPERTY_STRING`) |
| `int` / `int64` / `integer` / `bigint` | 10進符号付き64ビット整数として解析（`strconv.ParseInt(raw, 10, 64)`）。`[-2147483647, +2147483647]` は `0x12`、`-2147483648`（`INT32_MIN`）および32ビット範囲外は `0x15`（`scale = 0`）へ昇格します。 | `0x12` (`GQL_PROPERTY_INT`) または `0x15` (`GQL_PROPERTY_EXACT`) |
| `float` / `float64` / `double` | IEEE-754 binary64 として解析（`strconv.ParseFloat(raw, 64)`）。`NaN` および `±Infinity` を拒否し、`-0.0` と `+0.0` の符号ビットを区別します。 | `0x13` (`GQL_PROPERTY_FLOAT`) |
| `decimal` / `numeric` | 固定小数点数として解析（`model.ParseDecimal`）。末尾のゼロ（例: `"125.5000"` の `scale = 4`）を完全に保持します。 | `0x15` (`GQL_PROPERTY_EXACT`) |
| `bool` / `boolean` | `true`、`false`、`1`、`0`、`t`、`f`、`yes`、`no`、`y`、`n`（大文字小文字不問）を受け付けます。 | `0x11` (`GQL_PROPERTY_BOOL`) |
| `date` | ISO-8601 日付（`YYYY-MM-DD`）を検証し、正規化 UTF-8 文字列として保持します。 | `0x14` (`GQL_PROPERTY_STRING`) |
| `datetime` / `timestamp` | RFC 3339 / ISO-8601 タイムスタンプ（`time.RFC3339Nano`）を検証し、UTC RFC 3339 文字列へ正規化します。 | `0x14` (`GQL_PROPERTY_STRING`) |
| `json` | JSON として解析（`UseNumber()` 使用）し、`mapping.jsonPolicy`（`stringify` または `error`）を適用します。 | `0x14` (`GQL_PROPERTY_STRING`) |

### `job.yaml` 設定例 (`kind: csv`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  csv:
    baseDir: "./datasets/finbench"
    delimiter: ","
    nodes:
      - scope: "accounts"
        file: "accounts.csv"
        keyColumns: ["account_id"]
        labels: ["Account"]
        labelColumn: "extra_labels"
        labelDelimiter: ";"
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
        file: "transfers.csv"
        keyColumns: ["transfer_id"]
        label: "TRANSFERRED_TO"
        srcScope: "accounts"
        srcColumns: ["from_account_id"]
        dstScope: "accounts"
        dstColumns: ["to_account_id"]
        directed: true
        properties:
          amount:
            column: "amount"
            type: "decimal"
          tx_time:
            column: "tx_time"
            type: "datetime"
target:
  dsn: "postgres://postgres@localhost:5432/graphdb?sslmode=disable"
  targetGraph: "finbench"
mapping:
  deduplicateLabels: true
  jsonPolicy: "stringify"
limits:
  batchRows: 10000
  batchBytes: 33554432
```

---

## 3. コネクタ 2: PostgreSQL リレーショナル (`kind: postgres`)

PostgreSQL リレーショナルコネクタ（`internal/source/postgres/reader.go`）は、読み取り専用スナップショットとキーセットページネーションを用いて、既存のリレーショナルテーブルやビューからソース環境に負荷をかけずに頂点・エッジを抽出します。

### 主な機能

1. **ソース DB に影響を与えない読み取り専用抽出**:
   - `pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}` でトランザクションを開始します。
   - 書き込みロックを一切取得せず、ソース PostgreSQL データベース上の並行 OLTP トランザクションを阻害しません。
2. **決定論的キーセットページネーション (`WHERE (pk) > ($1) ORDER BY pk ASC LIMIT $2`)**:
   - 大規模テーブルで $O(N^2)$ の性能劣化を引き起こす `OFFSET N` を使用せず、`buildKeysetQuery` によって主キー列タプルの比較クエリを生成します。
     ```sql
     SELECT "customer_id"::text, "region_id"::text, "full_name", "credit_balance"
     FROM "public"."customers"
     WHERE ("customer_id"::text, "region_id"::text) > ($1::text, $2::text)
       AND (/* 任意の WHERE フィルタ */)
     ORDER BY "customer_id"::text ASC, "region_id"::text ASC
     LIMIT 1000;
     ```
   - 各バッチのコミット時に `{"mappingIndex": <int>, "lastKeys": ["..."]}` を `pgt_meta.migration_job` に記録します。
3. **複合キーの正規化（Composite Key Canonicalization）**:
   - 単一カラム主キーは `NewUTF8Key(kind, scope, keys[0])`（`KeyTypeUTF8 = 0x02`）として符号化されます。
   - 複合主キー（`len(keyColumns) > 1`）は `NewCompositeKey(kind, scope, components)`（`KeyTypeComposite = 0x04`）として要素数と各要素のバイト長プレフィックス付きで符号化されるため、`("a|b", "c")` と `("a", "b|c")` が衝突することはありません（`MIG-02`）。
4. **ロスレスな `pgtype.Numeric` 変換 (`formatPgNumeric`)**:
   - PostgreSQL の `NUMERIC` 型（`pgtype.Numeric`）を `Int * 10^Exp` 表現から直接10進文字列へ復元し、`model.ParseDecimal` によって末尾のゼロを含む小数点以下桁数（scale）を完全に保持します。`NUMERIC 'NaN'` は `ERR_NONFINITE_FLOAT` として確実に拒否します。

### `job.yaml` 設定例 (`kind: postgres`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: postgres
  postgres:
    dsn: "postgres://readonly_user@pg-source:5432/crm?sslmode=require"
    pageSize: 5000
    nodes:
      - scope: "customers"
        table: "public.customers"
        keyColumns: ["tenant_id", "customer_id"]
        labels: ["Customer"]
        where: "deleted_at IS NULL"
        properties:
          name: "full_name"
          credit_limit: "credit_limit"
          created_at: "created_at"
    edges:
      - scope: "subscriptions"
        table: "public.subscriptions"
        keyColumns: ["subscription_id"]
        label: "SUBSCRIBED_BY"
        srcScope: "customers"
        srcColumns: ["tenant_id", "customer_id"]
        dstScope: "customers"
        dstColumns: ["tenant_id", "account_manager_id"]
        directed: true
        properties:
          mrr: "monthly_recurring_revenue"
target:
  dsn: "postgres://postgres@pg18-target:5432/graphdb?sslmode=disable"
  targetGraph: "crm_graph"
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
  age:
    dsn: "postgres://postgres@age-source:5432/agedb?sslmode=disable"
    graphName: "social_network"
    pageSize: 5000
target:
  dsn: "postgres://postgres@pg18-target:5432/graphdb?sslmode=disable"
  targetGraph: "social_network"
mapping:
  deduplicateLabels: true
  jsonPolicy: "stringify"
```

---

## 5. コネクタ 4: Neo4j 4.4 & 5.x (`kind: neo4j`)

Neo4j コネクタ（`internal/source/neo4j/reader.go`）は、公式 Neo4j Go Driver v5（`github.com/neo4j/neo4j-go-driver/v5`）を用いて **Neo4j 4.4+** および **Neo4j 5.x**（Community / Enterprise）へ Bolt v4.4 / v5 プロトコル（`bolt://`、`bolt+s://`、`neo4j://`、`neo4j+s://`）で接続します。

### 主な機能

1. **Bolt v4.4 / v5 読み取り専用セッション**:
   - 指定された `database`（省略時は `"neo4j"`）に対して `neo4j.AccessModeRead` セッションを開きます。
   - パスワードは `job.yaml` の `password` または環境変数 `NEO4J_PASSWORD` から取得します。
2. **決定論的キーセットページネーションとラベル別並列スライス**:
   - ビジネスキー属性によるページネーション（`n.<nodeKeyProperty> > $last_id ORDER BY n.<nodeKeyProperty> ASC LIMIT $limit`）、ラベル別プレフィックス範囲による並列ユニット分割（`PartitionedReader`）、および内部ID／要素IDによるページネーション（Neo4j 5.x の `elementId(n) > $after`、Neo4j 4.4 の `id(n) > $last_id`）に対応しています。
   - ユニット単位のカーソルを `pgt_meta.unit_progress` および `pgt_meta.migration_job` に保存し、中断時には正確な頂点・リレーションシップ境界から再開します。
3. **マルチラベル頂点と有向リレーションシップの抽出**:
   - 頂点の全ラベル `labels(n)`（1〜16個、`model.NormalizeNodeLabels` により辞書順ソート）と `properties(n)` を抽出します。
   - 有向リレーションシップ `MATCH (s)-[r]->(t)` のタイプ `type(r)`、両端点、および `properties(r)` を抽出します。
   - `neo4j.Date`、`neo4j.LocalTime`、`neo4j.LocalDateTime`、`neo4j.Time`、`time.Time` を正規化された ISO-8601 / RFC 3339 文字列へ変換し、`decimalProperties` に指定された属性を `ValDecimal`（`0x15`）として保持します。

### `job.yaml` 設定例 (`kind: neo4j`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: neo4j
  neo4j:
    uri: "neo4j+s://a1b2c3d4.databases.neo4j.io:7687"
    username: "neo4j"
    password: "${NEO4J_PASSWORD}"
    database: "neo4j"
    nodeKeyProperty: "external_id"     # 任意: 自然キー属性を使用（省略時は内部ID/elementIdを使用）
    edgeKeyProperty: "rel_id"          # 任意: リレーションシップのキー属性
    decimalProperties: ["amount", "balance", "interest_rate"]
    pageSize: 5000
target:
  dsn: "postgres://postgres@pg18-target:5432/graphdb?sslmode=disable"
  targetGraph: "neo4j_migrated"
mapping:
  deduplicateLabels: true
  jsonPolicy: "stringify"
```

---

## 6. コネクタ 5: Azure Cosmos DB (`kind: cosmos`)

Azure Cosmos DB コネクタ（`internal/source/cosmos/reader.go`）は、Azure SDK for Go（`github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos` および `sdk/azidentity`）上に構築されたデュアルモード・高スループット抽出器です。以下の2つの動作モードをサポートしています。

- **モード A: NoSQL ドキュメント + RFC 6901 JSON Pointer モード (`mode: nosql` / `options.mode: nosql`)**
- **モード B: Cosmos DB Gremlin グラフモード (`mode: gremlin` / `options.mode: gremlin`)**

---

### モード A: NoSQL ドキュメント + RFC 6901 JSON Pointer モード (`mode: nosql`)

NoSQL モードでは、1つ以上の Cosmos DB コンテナに格納された任意の階層構造 JSON ドキュメントから、**RFC 6901 JSON Pointer** を用いて頂点キー、ラベル、端点、ネスト属性を抽出します。

#### 1. Gateway 互換クロスパーティション射影と `ContinuationToken` ページネーション (`cosmosOpenPage` / `stripOrderBy`)

- マルチパーティションの Cosmos DB コンテナに対して Azure Cosmos DB Gateway（`https://<account>.documents.azure.com:443/`）経由でクロスパーティション `ORDER BY c.id ASC` クエリを実行すると、インデックス設定や Gateway 制約により `BadRequest` が返される場合があります。
- `cosmosOpenPage`（`internal/source/cosmos/reader.go`）はこれを自動的に処理します。
  1. まず `BuildKeysetQuery(whereClause, lastID)` により `SELECT * FROM c WHERE (c.id > @last_id) ORDER BY c.id ASC` を構築します。
  2. `azcosmos.QueryOptions{PageSizeHint: pageSize, ContinuationToken: token}` を指定して `NewQueryItemsPager` を実行します。
  3. クロスパーティション `ORDER BY` に対して Gateway が `BadRequest` を返した場合、`stripOrderBy` により自動的に `ORDER BY c.id ASC` を除去し、Cosmos DB ネイティブの `ContinuationToken` とキーセットフィルタ（`c.id > @last_id`）を組み合わせて決定論的にページネーションを継続します。
- バッチごとに `{"mappingIndex": <int>, "lastId": "<doc_id>", "continuationToken": "<token>"}` を `pgt_meta.migration_job` に永続化します。

#### 2. RFC 6901 JSON Pointer によるネスト属性抽出 (`ExtractJSONPointer`)

- すべての JSON Pointer は `/` で始まります（例: `/meta/key`、`/profile/tier`、`/address/city`、`/items/0/sku`）。
- RFC 6901 のエスケープ解除規則に従い、`~1` $\to$ `/`、`~0` $\to$ `~` の順で正確に展開します（`unescapeJSONPointerToken`）。
- ネストされた JSON オブジェクト（`map[string]any`）および 0 始まりの配列インデックス（`[]any`）のトラバースに対応しています。
- `nodePropsPointer` / `edgePropsPointer` でオブジェクト全体を一括抽出する際、Cosmos DB のシステムメタデータ属性（`_rid`、`_self`、`_etag`、`_attachments`、`_ts`）を自動的に除外します。

#### `job.yaml` 設定例 (`kind: cosmos`、モード A: `nosql`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    mode: "nosql"                     # モード A: NoSQL ドキュメント + JSON Pointer モード
    useDefaultAzureCredential: true   # パスワードレス Microsoft Entra ID RBAC
    pageSize: 1000
    nodes:
      - scope: "entities"
        container: "vertices"
        keyPointer: "/meta/key"
        labelsPointer: "/meta/labels"
        filter: "IS_DEFINED(c.meta.key)"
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
        container: "edges"
        keyPointer: "/id"
        labelPointer: "/rel/label"
        srcScope: "entities"
        srcKeyPointer: "/rel/from"
        dstScope: "entities"
        dstKeyPointer: "/rel/to"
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
  dsn: "postgres://postgres@localhost:5432/graphdb?sslmode=disable"
  targetGraph: "cosmos_nosql_graph"
mapping:
  deduplicateLabels: true
  jsonPolicy: "stringify"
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
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    container: "gremlin"
    mode: "gremlin"                   # モード B: Gremlin 内部ドキュメントの高速 NoSQL 直接読み取り
    useDefaultAzureCredential: true
    decimalProperties: ["salary", "weight", "allocation"]
    pageSize: 1000
target:
  dsn: "postgres://postgres@localhost:5432/graphdb?sslmode=disable"
  targetGraph: "cosmos_gremlin_graph"
mapping:
  deduplicateLabels: true
  jsonPolicy: "stringify"
```

---

### 認証方式: Entra ID RBAC (`default_azure_credential`) とマスターキー (`key_env`)

Cosmos DB コネクタは2種類の認証方式をサポートしています（`internal/source/cosmos/reader.go` の `newCosmosClient`）。

1. **パスワードレス Microsoft Entra ID データプレーン RBAC（本番推奨）**:
   - `useDefaultAzureCredential: true` の場合（またはキー環境変数が未指定の場合）に有効化されます。
   - `azidentity.NewDefaultAzureCredential(nil)` を使用し、Azure CLI（`az login`）、マネージド ID、Workload Identity Federation、環境変数クレデンシャルに対応します。
   - **`disableLocalAuth: true`**（ローカルマスターキー無効化）および **Network Security Perimeter（NSP）** で保護されたセキュアな Cosmos DB アカウント向けに設計されています。
   - 実行プリンシパルに **Cosmos DB Built-in Data Reader** ロール定義（`00000000-0000-0000-0000-000000000001`）または **Cosmos DB Built-in Data Contributor**（`00000000-0000-0000-0000-000000000002`）が割り当てられている必要があります（`infra/modules/cosmos-data.bicep`）。
2. **環境変数経由のマスターキー認証 (`authEnv` / `key_env`)**:
   - `authEnv: "COSMOS_KEY"`（またはデフォルトの `COSMOS_KEY` / `AZURE_COSMOS_KEY` 環境変数）からマスターキーを読み取り、`azcosmos.NewKeyCredential(key)` で認証します。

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

各コネクタが抽出したノードキーおよびエッジキーは、自己区切りバイナリ形式（`internal/model/model.go` の `Key.CanonicalBytes()`）に符号化されて `pgt_meta.id_map.src_key` に格納されます。

```text
+---------------+-------------------+------------------+-------------+----------------------+
| EntityKind(1B)| ScopeLen(u32 BE)  | Scope UTF-8 Bytes| KeyType(1B) | KeyType ペイロード   |
| 'N' または 'E'| 4 バイト          | N バイト         | 0x01..0x04  | 自己区切り構造       |
+---------------+-------------------+------------------+-------------+----------------------+
```

- **`0x01` (`KeyTypeInt64`)**: 8バイト・ビッグエンディアン2の補数表現の符号付き64ビット整数（`age` および整数キーの `neo4j` で使用）。
- **`0x02` (`KeyTypeUTF8`)**: 4バイト・ビッグエンディアンのバイト長 ＋ UTF-8 バイト列（単一列の `csv`、`postgres`、`neo4j`、`cosmos` で使用）。
- **`0x03` (`KeyTypeBytes`)**: 4バイト・ビッグエンディアンのバイト長 ＋ 生バイト列。
- **`0x04` (`KeyTypeComposite`)**: 4バイト・ビッグエンディアンの要素数 ＋ 各要素の `(KeyType(1B) || Length(4B) || Bytes)`（複合主キーの `csv` および `postgres` で使用）。

`KeyType` タグ（`0x01..0x04`）と明示的なバイト長プレフィックスが含まれるため、`int64(7)` と `string("7")`、あるいは複合キー `("a|b", "c")` と `("a", "b|c")` が衝突しないことが形式的に証明されています（`formal/Migration.lean` の `encodeKey_injective`）。
