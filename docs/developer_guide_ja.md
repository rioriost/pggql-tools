# pggql-tools 開発者＆アーキテクチャガイド

[English](developer_guide_en.md) | **日本語** | [README](../README.ja.md)

本ガイドでは、**pggql-tools** のパッケージ別内部アーキテクチャ、`internal/target/pggql/writer.go` と PostgreSQL 18 / 19 上の `pggql`（`pg_gql`）`native-typed-v3` ストレージエンジンとの連携仕様、新規 `source.Reader`（`SourceReader`）コネクタの実装手順、ローカルおよび Azure クラウドを用いた E2E テスト手順、ならびにリリース・パッケージングワークフローを解説します。

---

## 目次

1. [パッケージ別アーキテクチャ](#1-パッケージ別アーキテクチャ)
2. [ターゲット Writer の内部構造 (`internal/target/pggql/writer.go`)](#2-ターゲット-writer-の内部構造-internaltargetpggqlwritergo)
3. [新規 `source.Reader` コネクタの実装方法](#3-新規-sourcereader-コネクタの実装方法)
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
| [`internal/model`](../internal/model) | `Key`, `DecimalValue`, `NodeRecord`, `EdgeRecord`, `Cursor` | 型付き値、外部キー、再開位置 |
| [`internal/config`](../internal/config) | `JobConfig`, `LoadJobConfig`, `LoadPlanDocument` | 設定の既定値（1バッチ4,096行、8 MiB）とプランの整合性検査 |
| [`internal/source`](../internal/source) | `Reader`, `Inspection`, `NodeIterator`, `EdgeIterator` | 移行元の調査と再開可能な読み取り |
| [`internal/ledger`](../internal/ledger) | `EnsureMetadata`, `GetOrCreateJob`, `AdvanceJobWatermark` | ジョブの所有権、バッチ記録、連続して確定した範囲の管理 |
| [`internal/target/pggql`](../internal/target/pggql) | `PrepareJob`, `FinalizeNodes`, `FinalizeGraph`, `PublishGraph` | 隔離されたグラフへの書き込み、隣接情報の構築、公開 |
| [`internal/pipeline`](../internal/pipeline) | `RunLoadWithJobID`, `RunStats` | 頂点・辺の並列書き込みとチェックポイント管理 |
| [`internal/verify`](../internal/verify) | `RunVerify`, `Result` | 構造、ダイジェスト、GQLの照合 |
| [`internal/plan`](../internal/plan) | `RunPlan` | 移行元の調査と接続設定がある場合の移行先確認 |
| [`internal/job`](../internal/job) | `ExecuteLoad`, `ExecuteStatus`, `ExecuteVerify`, `ExecutePublish` | CLI操作と移行先の状態の調整 |
| [`internal/report`](../internal/report) | `NewLoadReport`, `NewVerifyReport`, `WriteJSON` | CLIのJSON出力 |

---

## 2. ターゲット Writer の内部構造 (`internal/target/pggql/writer.go`)

1. `PrepareJob` は作業用グラフをジョブとスキーマに対応付けます。グラフ名だけで所有権を判定できません。識別情報の不一致は `pgt_meta.graph_owner` と `gql.graphs` を確認してください。
2. `CommitNodeBatchWorker` と `CommitEdgeBatchWorker` はトランザクション内で設定を切り替え、一時表と `pgx.CopyFrom` で書き込みます。頂点の対応表は辺の端点解決に使い、辺の対応表は外部キーを保存します。各ワーカーが独立にバッチを確定し、`AdvanceJobWatermark` が連続して確定した位置まで進めます。確定済みバッチと異なる内容での再試行はエラーになります。
3. `FinalizeGraph` は辺から入方向と出方向の隣接情報を再構築し、`_adj_delta` が空であることを確認して `pgt_meta.edge_map` を含む統計を更新します。検証完了まで移行元の更新を止めてください。
4. 公開には現在のグラフと台帳に対する検証が必要です。再検証に失敗したり中断したりすると公開できません。`PublishGraph` は所有権と検証結果を照合し、グラフ名の変更と任意の読み取り権限の付与を同じトランザクションで確定します。一括書き込みのためのトリガー停止設定を手作業での台帳編集に使わないでください。

台帳の更新時に、所有記録があるジョブの旧 `VERIFIED` 結果を一度だけ無効化します。公開前に `verify` を再実行してください。所有記録がないジョブは、新しいグラフ名で再移行してください。

---

## 3. 新規 `source.Reader` コネクタの実装方法

`internal/source/<connector>` に[読み取りと反復処理のインターフェース](../internal/source/source.go)を実装します。[config](../internal/config/config.go) に設定を追加し、[factory.OpenReader](../internal/source/factory/factory.go) に生成処理を登録します。

```go
type Reader interface {
    Inspect(context.Context) (*source.Inspection, error)
    OpenNodes(context.Context, *model.Cursor) (source.NodeIterator, error)
    OpenEdges(context.Context, *model.Cursor) (source.EdgeIterator, error)
    Close() error
}
```

固定した移行元を識別できるフィンガープリントを返します。各レコードに `Cursor` を含め、nil なら先頭、保存済みカーソルなら最初の未読レコードから開始します。JSONの保存と復元で整数キーの精度を保ってください。ページ境界とページ途中で中断し、再試行でページサイズが変わる場合も検証します。

キーは `model.NewInt64Key`、`model.NewUTF8Key`、`model.NewGraphIDKey` のいずれかで生成します。`FromKey` と `ToKey` のスコープ・型を参照先の頂点キーにそろえます。ラベルの正規化とプロパティの検証を行い、中断前に確定した分と再開後の出力を連結して、中断なしの場合と一致することをテストします。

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

```sh
make vet
make test
go test -race -tags=simfault ./...
make test-formal
make test-tla
python3 -m unittest discover -s packaging
```

### ローカル統合試験

PGのバージョンごとに使い捨ての移行先を用意します。Go、Python 3、`psql`、起動済みのコンテナ環境が必要です。macOSでApple Containerを使うときは `CONTAINER=container` に変更してください。`PGGQL_TOOLS_BIN` に既存の実行ファイルを指定しなければ、スクリプトは現在の作業ツリーからビルドします。

```sh
export CONTAINER=docker PGGQL_CONTRACT_TESTS=1
for pg in 18 19; do
  sh tools/test-pggql-compat.sh "docker.io/rioriost/pggql:1.0.0-pg$pg" "554$pg" || exit 1
done
```

中断・再開、再実行、公開、GQLの直接実行、tiny CSVの記録検査を `wal_compression=zstd` で実行します。Neo4jの再開キーの検査には [CIのテストデータ](../.github/workflows/ci.yml) を使います。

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

[リリース処理](../.github/workflows/release.yml)は試験後、Linux・macOS・Windows向けのamd64版とarm64版をビルドします。[Debian用スクリプト](../tools/build-deb-package.sh)でもamd64版とarm64版を作成します。計8ファイルを `SHA256SUMS` と照合します。[Homebrewの定義](../packaging/homebrew/pggql-tools.rb)はソースのコミットを固定しているため、別途更新が必要です。

公開前に[上流との同期処理](../.github/workflows/pggql-sync.yml)で両PGバージョンとの互換性を確認します。手動でリハーサルする場合はバージョンを指定し、`create_release` を無効にします。ローカルでは `make build VERSION="$VERSION"` と `./bin/pggql-tools version` でバージョン情報を確認します。リンカー変数は `main.Version`、`main.Commit`、`main.BuildDate` です。

リリースタグまたは公開を明示した実行でGitHubの成果物を公開し、[イメージ配布](../.github/workflows/docker-publish.yml)を呼び出します。通常のブランチへのpushではCIを実行します。プレリリースで `latest` を上書きしたり、既存の公開タグを別のコミットに移動したりしないでください。
