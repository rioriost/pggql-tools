# pggql-tools 形式検証ガイド (Lean 4 & TLA+)

[English](README.md) | **日本語** | [README](../README.ja.md)

**pggql-tools** は、プロパティグラフ移行の正確性と耐障害性を数学的に保証するため、形式手法（Formal Verification）を全面的に採用しています。スカラー属性ワイヤタグ変換（`MIG-01`）、ソース・ターゲット間のキー全単射とエッジ端点準同型保存（`MIG-02`）、クラッシュ安全な冪等バッチ再生（`MIG-03`）、および3階層グラフ同型検証（`MIG-04`）の各規約は `spec/MIG-01..04.md` で定義され、**Lean 4**（`formal/Migration.lean`、**`sorry` 公理ゼロ**）による定理証明と **TLA+**（`formal/tla/Recovery.tla`）による状態遷移モデル検査によって検証されています。

---

## 目次

1. [トレーサビリティマトリクス: 仕様・形式モデル・Go 実装の対応](#1-トレーサビリティマトリクス-仕様形式モデルgo-実装の対応)
2. [Lean 4 による形式証明 (`formal/Migration.lean`)](#2-lean-4-による形式証明-formalmigrationlean)
   - [T1: `T1_type_mapping_total_deterministic` (`unpack_pack_id`)](#t1-t1_type_mapping_total_deterministic-unpack_pack_id)
   - [T2: `T2_int32_min_promoted_to_exact` (`pack_int32Min_promotes_to_decimal`)](#t2-t2_int32_min_promoted_to_exact-pack_int32min_promotes_to_decimal)
   - [T3: `T3_node_key_bijection` (`encodeKey_injective` & `IdMap.toDst_injective`)](#t3-t3_node_key_bijection-encodekey_injective--idmaptodst_injective)
   - [T4: `T4_edge_endpoint_preservation` (`mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id` & `mapEdge_injective`)](#t4-t4_edge_endpoint_preservation-mapedge_preserves_endpoints-unmapedge_mapedge_id--mapedge_injective)
   - [T5: `T5_batch_resume_idempotent` (`applyBatch_idempotent`)](#t5-t5_batch_resume_idempotent-applybatch_idempotent)
   - [T6: `T6_tier1_necessary_for_isomorphism` (MIG-04 必要条件と端点逆写像)](#t6-t6_tier1_necessary_for_isomorphism-mig-04-必要条件と端点逆写像)
3. [TLA+ クラッシュリカバリ仕様 (`formal/tla/Recovery.tla`)](#3-tla-クラッシュリカバリ仕様-formaltlarecoverytla)
   - [ステートマシンと状態変数](#ステートマシンと状態変数)
   - [安全性不変条件 (Safety Invariants)](#安全性不変条件-safety-invariants)
4. [ローカルおよび CI での形式検証の実行方法](#4-ローカルおよび-ci-での形式検証の実行方法)

---

## 1. トレーサビリティマトリクス: 仕様・形式モデル・Go 実装の対応

`spec/` 配下のすべての規範仕様は、`formal/Migration.lean` の機械検証済み定理、`formal/tla/Recovery.tla` の時相安全性不変条件、および `internal/` 配下の本番 Go 実装と1対1で対応しています。

| 仕様 ID | 規範契約の内容 | Lean 4 定義＆定理 (`formal/Migration.lean`) | TLA+ アクション＆不変条件 (`formal/tla/Recovery.tla`) | Go 実装 (`internal/*`) |
| :--- | :--- | :--- | :--- | :--- |
| **[`MIG-01`](../spec/MIG-01-type-mapping.md)** | 全域かつ決定論的なスカラー型写像（`0x11..0x15`）、`-2147483648`（`INT32_MIN`）の `0x15` 昇格、`DECIMAL` スケール保持、`-0.0` と `+0.0` の区別、埋め込み NUL UTF-8。 | `Scalar`, `PackedScalar`, `packScalar`, `unpackScalar`, `normalizeScalar`, `unpack_pack_id` (`T1_type_mapping_total_deterministic`), `pack_int32Min_promotes_to_decimal` (`T2_int32_min_promoted_to_exact`) | `Preflight`（UTF-8、`wal_level <> 'logical'`、およびスカラー往復検証をロード前に強制） | `internal/model/model.go` (`Value`, `ParseDecimal`, `WriteCanonicalDigest`), `internal/target/pggql/writer.go` (`PreflightCheck`, `CommitNodeBatch`, `CommitEdgeBatch`) |
| **[`MIG-02`](../spec/MIG-02-key-mapping.md)** | 衝突のない正規化ソースキー符号化（`0x01..0x04`）、全単射 `IdMap`（`pgt_meta.id_map`）、およびエッジ端点保存（`src`, `dst`, 多重辺, 自己ループ）。 | `Key`, `EncodedKey`, `encodeKey`, `decodeKey`, `decodeKey_encodeKey`, `encodeKey_injective`, `IdMap`, `IdMap.toDst_injective` (`T3_node_key_bijection`), `mapEdge`, `unmapEdge`, `mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id`, `mapEdge_injective` (`T4_edge_endpoint_preservation`) | `CommitNodeBatch(b)`, `CommitEdgeBatch(e)`, `NoDuplicateNodes` (`NoDuplicateGraphId`), `NoDanglingEdges` (`NoOrphanEdges`) | `internal/model/model.go` (`Key.CanonicalBytes`, `DecodeKey`), `internal/target/pggql/writer.go` (`_pgt_alloc_nodes`, `_pgt_alloc_edges`, `pgt_meta.id_map`) |
| **[`MIG-03`](../spec/MIG-03-recovery.md)** | クラッシュ安全な再開可能ステートマシン、フェンシング世代 `epoch`、単一トランザクションでのバッチ＋カーソルコミット、冪等バッチ再生、`gql.compact` 収束。 | `Batch`, `BatchLedgerState`, `applyBatch`, `applyBatch_idempotent` (`T5_batch_resume_idempotent`) | `CommitNodeBatch`, `CommitEdgeBatch`, `CompactGraphStep`, `Crash`, `Restart`, `TypeOK` (`AtomicBatchCursorConsistency`), `NoUncompactedDeltaOnVerify` | `internal/ledger/ledger.go` (`CheckBatchInTx`, `RecordBatchInTx`, `IncrementEpoch`), `internal/job/runner.go` (`RunLoad`, `RunResume`) |
| **[`MIG-04`](../spec/MIG-04-equivalence.md)** | 3階層数学的等価性検証（Tier 1: 件数・次数分布、Tier 2: ワイヤタグ分岐による全件 SHA-256 マルチセットダイジェスト、Tier 3: 境界値センチネル）および公開前検証ゲート。 | `unmapEdge_mapEdge_id`, `unpack_pack_id`, `mapEdge_injective` (`T6_tier1_necessary_for_isomorphism`) | `VerifyGraph`, `PublishGraph`, `NoUncompactedDeltaOnVerify`, `PublishedImpliesVerified` | `internal/verify/verifier.go` (`Run`, `verifyTargetNodes`, `verifyTargetEdges`), `internal/target/pggql/writer.go` (`PublishGraph`, `GrantReadPrivileges`) |

---

## 2. Lean 4 による形式証明 (`formal/Migration.lean`)

`formal/Migration.lean` は外部パッケージ依存を持たない自己完結型の Lean 4 モジュール（`namespace PggqlTools.Formal`）であり、**未証明の `sorry` や独自公理（`axiom`）を一切含みません**。以下に6つの主要定理（`T1`〜`T6`）と `formal/Migration.lean` 内の定義・定理の対応を解説します。

---

### T1: `T1_type_mapping_total_deterministic` (`unpack_pack_id`)

- **対応仕様**: [`spec/MIG-01-type-mapping.md`](../spec/MIG-01-type-mapping.md) (§1–§4)
- **Lean 4 宣言**: `Scalar`, `PackedScalar`, `packScalar`, `unpackScalar`, `normalizeScalar`, `theorem unpack_pack_id`
- **定理の記述**:
  ```lean
  theorem unpack_pack_id (s : Scalar) :
      unpackScalar (packScalar s) = some (normalizeScalar s)
  ```
- **証明内容**:
  1. `packScalar : Scalar → PackedScalar` は、正規化スカラー領域 `Scalar`（`.bool`、`.int32`、`.float64Bits`、`.utf8`、`.decimal coeff scale`）のすべての値を対応するワイヤタグ（`0x11..0x15`）付きペイロードへ写像する **全域（Total）かつ決定論的（Deterministic）な関数** です。
  2. ワイヤタグに基づくアンパック関数 `unpackScalar`（Go 実装 `internal/verify/verifier.go` の `get_byte(gql.property_scalar_send(u.val), 0)` に対応）は、正規化関数 `normalizeScalar` のもとで `packScalar` の厳密な左逆写像となります。
  3. これにより、真偽値（`0x11`）、対称32ビット整数 `[-2147483647, +2147483647]`（`0x12`）、`-0.0` と `+0.0` のビットパターンを保持する IEEE-754 float64（`0x13`）、埋め込み `U+0000` を含む UTF-8 文字列（`0x14`）、および小数点以下桁数 `scale` を保持する固定小数点数 `(coeff, scale)`（`0x15`）が情報欠落なく往復変換されることが保証されます。

---

### T2: `T2_int32_min_promoted_to_exact` (`pack_int32Min_promotes_to_decimal`)

- **対応仕様**: [`spec/MIG-01-type-mapping.md`](../spec/MIG-01-type-mapping.md) (§2、`INT32_MIN = -2147483648` 境界規則)
- **Lean 4 宣言**: `int32Min`, `isCompactInt32`, `theorem pack_int32Min_promotes_to_decimal`
- **定理の記述**:
  ```lean
  theorem pack_int32Min_promotes_to_decimal :
      (packScalar (.int32 int32Min)).tag = tagPropExact ∧
      unpackScalar (packScalar (.int32 int32Min)) = some (.decimal int32Min 0) := by
    decide
  ```
- **証明内容**:
  - `pggql` の C ストレージ層（`src/record.c`）では、コンパクト32ビット整数タグ `GQL_PROPERTY_INT`（`0x12`）に格納される値域が対称区間 `[-2147483647, +2147483647]` に限定されています。
  - 32ビット最小値 `-2147483648`（`int32Min`）をパックすると、`isCompactInt32 (-2147483648)` が `false` となり、ワイヤタグは `tagPropExact`（`0x15`、`GQL_PROPERTY_EXACT`）へ昇格し、アンパック時には `some (.decimal (-2147483648) 0)` として復元されます。
  - Go 実装の `model.Value.WriteCanonicalDigest`（`internal/model/model.go`）はこの境界条件（`v.Int64 >= -2147483647 && v.Int64 <= 2147483647`）をそのまま実装しており、`-2147483648` を含むノード・エッジでも Tier 2 ダイジェストが完全に一致することを保証します。

---

### T3: `T3_node_key_bijection` (`encodeKey_injective` & `IdMap.toDst_injective`)

- **対応仕様**: [`spec/MIG-02-key-mapping.md`](../spec/MIG-02-key-mapping.md) (§1–§2)
- **Lean 4 宣言**: `Key`, `EncodedKey`, `encodeKey`, `decodeKey`, `theorem decodeKey_encodeKey`, `theorem encodeKey_injective`, `structure IdMap`, `theorem IdMap.toDst_injective`
- **定理の記述**:
  ```lean
  theorem decodeKey_encodeKey (k : Key) : decodeKey (encodeKey k) = some k

  theorem encodeKey_injective {k₁ k₂ : Key} (h : encodeKey k₁ = encodeKey k₂) : k₁ = k₂

  theorem IdMap.toDst_injective (m : IdMap) {k₁ k₂ : Key} (h : m.toDst k₁ = m.toDst k₂) :
      k₁ = k₂
  ```
- **証明内容**:
  1. **自己区切りキー符号化の単射性 (`encodeKey_injective`)**: 1バイトの `KeyKind` タグ（`0x01` `int64`、`0x02` `str`、`0x03` `bytes`、`0x04` `composite`）と明示的な長さプレフィックスを付与することで、異なる2つのソースキー（`k₁ ≠ k₂`）が `pgt_meta.id_map.src_key` 上で衝突することは絶対にありません（例: `.int64 7` と `.str "7"`、あるいは区切り文字を含む複合キー同士の非衝突）。
  2. **ノードキー全単射 (`IdMap.toDst_injective`)**: 左逆写像 `left_inv` と右逆写像 `right_inv` を持つ `IdMap`（PostgreSQL 上では `pgt_meta.id_map` の `PRIMARY KEY (job_id, kind, scope, src_key)` と `UNIQUE (job_id, kind, dst_id)` 制約により強制）において、すべての異なるソースノードキーは重複のない一意な 64ビット `GraphId` に写像されます。

---

### T4: `T4_edge_endpoint_preservation` (`mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id` & `mapEdge_injective`)

- **対応仕様**: [`spec/MIG-02-key-mapping.md`](../spec/MIG-02-key-mapping.md) (§3–§4)
- **Lean 4 宣言**: `structure Edge`, `mapEdge`, `unmapEdge`, `theorem mapEdge_preserves_endpoints`, `theorem unmapEdge_mapEdge_id`, `theorem mapEdge_injective`
- **定理の記述**:
  ```lean
  theorem mapEdge_preserves_endpoints (m : IdMap) (e : Edge Key) :
      (mapEdge m e).src = m.toDst e.src ∧
      (mapEdge m e).dst = m.toDst e.dst ∧
      (mapEdge m e).edgeKey = e.edgeKey ∧
      (mapEdge m e).label = e.label ∧
      (mapEdge m e).directed = e.directed

  theorem unmapEdge_mapEdge_id (m : IdMap) (e : Edge Key) :
      unmapEdge m (mapEdge m e) = e

  theorem mapEdge_injective (m : IdMap) {e₁ e₂ : Edge Key}
      (h : mapEdge m e₁ = mapEdge m e₂) : e₁ = e₂
  ```
- **証明内容**:
  1. **端点接続関係の準同型保存 (`mapEdge_preserves_endpoints`)**: ソースエッジ `e : Edge Key` を `IdMap` によってターゲット空間 `Edge GraphId` に写像する `mapEdge` は、始点 `src`、終点 `dst`、エッジキー、ラベル、有向フラグを正確に保存します。
  2. **多重辺と自己ループの保存 (`mapEdge_injective`)**: `mapEdge` はエッジ全体に対して単射であるため、同一の `(src, dst, label, directed)` を持つ多重辺（`e₁ ≠ e₂`）が潰れることはなく、自己ループ（`e.src = e.dst`）もターゲット上で自己ループ（`m.toDst e.src = m.toDst e.dst`）として保存されます。
  3. **検証時の逆写像の完全性 (`unmapEdge_mapEdge_id`)**: `internal/verify/verifier.go` がターゲットエッジの `src`/`dst` `graphid` を `pgt_meta.id_map` で逆引き（`unmapEdge`）すると、元の `Edge Key` が完全に復元されます。

---

### T5: `T5_batch_resume_idempotent` (`applyBatch_idempotent`)

- **対応仕様**: [`spec/MIG-03-recovery.md`](../spec/MIG-03-recovery.md) (§2–§3)
- **Lean 4 宣言**: `structure Batch`, `structure BatchLedgerState`, `def applyBatch`, `theorem applyBatch_idempotent`
- **定理の記述**:
  ```lean
  def applyBatch {α : Type} (st : BatchLedgerState α) (b : Batch α) : BatchLedgerState α :=
    if b.id ∈ st.B then
      st
    else
      { B := b.id :: st.B
        committedRows := st.committedRows ++ b.rows }

  theorem applyBatch_idempotent {α : Type} (st : BatchLedgerState α) (b : Batch α) :
      applyBatch (applyBatch st b) b = applyBatch st b
  ```
- **証明内容**:
  - 単一トランザクション内で `b.id ∈ st.B`（`pgt_meta.batch_log`）を検査し、未コミットの場合のみ `b.id` の記録と `b.rows` の挿入をアトミックに行う `applyBatch` は、コミット応答消失後の再試行や `pggql-tools resume` によって同一バッチ `b` が何度再送されても、コミット済みバッチ集合 `B` とテーブル行 `committedRows` の双方を一切変化させない（冪等である）ことを証明しています。

---

### T6: `T6_tier1_necessary_for_isomorphism` (MIG-04 必要条件と端点逆写像)

- **対応仕様**: [`spec/MIG-04-equivalence.md`](../spec/MIG-04-equivalence.md) (§1–§3)
- **Lean 4 定理群と検証エンジンの結合**:
  - `IdMap.toDst_injective`（全単射による頂点濃度保存 $|V_S| = |V_T|$）、`mapEdge_injective`（単射によるエッジ濃度保存 $|E_S| = |E_T|$ および入次数・出次数分布保存）、`unmapEdge_mapEdge_id`（端点逆写像の完全性）、および `unpack_pack_id`（`normalizeScalar` のもとでの属性値復元）の組み合わせにより構成されます。
  - 頂点数・エッジ数・ラベル別件数・入出次数分布ヒストグラム（Tier 1）はラベル付きプロパティマルチグラフ同型の必須条件であり、不一致があれば $O(1)$ の SQL 集約クエリで即座に棄却できます。さらに Tier 2（全要素の逆写像＋アンパックによる SHA-256 マルチセットダイジェスト照合）と Tier 3（自己ループ、多重辺、境界値センチネル照合）を通過することで、公開前に構造・属性の完全な等価性が確立されます。

---

## 3. TLA+ クラッシュリカバリ仕様 (`formal/tla/Recovery.tla`)

Lean 4 がデータレベルの単射性・型ラウンドトリップ・単一バッチの冪等性を証明するのに対し、**`formal/tla/Recovery.tla`** は `pggql-tools` の **時相的な状態遷移と任意のタイミングでのクラッシュ・再開（`spec/MIG-03-recovery.md` および `spec/MIG-04-equivalence.md`）** をモデル検査します。

### ステートマシンと状態変数

`Recovery.tla` は、8つのライフサイクル状態（`PLANNED` $\to$ `PREFLIGHTED` $\to$ `STAGE_NODES` $\to$ `FINALIZE_NODES` $\to$ `STAGE_EDGES` $\to$ `FINALIZE_GRAPH` $\to$ `VERIFIED` $\to$ `PUBLISHED`）と10個の状態変数をモデル化しています。

- `state`: `pgt_meta.migration_job` の現在のライフサイクル状態。
- `epoch`: `Restart`（`pggql-tools resume`）のたびに単調増加するフェンシング世代カウンタ。
- `inCrash`: 非終端状態の任意のタイミングでワーカープロセスがクラッシュしたことを表す真偽値。
- `committedNodeBatches` / `committedEdgeBatches`: `pgt_meta.batch_log` に記録されたコミット済みバッチ集合。
- `nodeRows` / `edgeRows`: `<storage_schema>.nodes` および `<storage_schema>.edges` にコミットされた物理行。
- `idMap`: `pgt_meta.id_map` に登録されたソースノードキー集合。
- `adjDeltaCount`: `<storage_schema>._adj_delta` に残存する未コンパクション行数（`CommitEdgeBatch` 時の `gql._record_adjacency()` で増加し、`CompactGraphStep` の `SELECT gql.compact(storage_schema, 4096)` で `0` に収束）。
- `verifiedEpoch`: `VerifyGraph` が `PASS` を記録した時点の `epoch`。

### 安全性不変条件 (Safety Invariants)

複合不変条件 `Safety == TypeOK /\ NoDuplicateNodes /\ NoDanglingEdges /\ NoUncompactedDeltaOnVerify /\ PublishedImpliesVerified` は、任意の `Crash` と `Restart` のインターリーブのもとで以下の安全性特性を検証します。

| 概念上の不変条件名 | `Recovery.tla` 内の定義名 | 保証される安全性特性 |
| :--- | :--- | :--- |
| **`NoDuplicateGraphId`** | **`NoDuplicateNodes`** | `\A i, j \in 1..Len(nodeRows) : (i /= j) => (nodeRows[i] /= nodeRows[j])` かつ `Len(nodeRows) = Cardinality(idMap)`。任意のクラッシュやバッチ再送が発生しても、同一ノードが重複挿入されたり重複した `graphid` が割り当てられることはありません。 |
| **`NoOrphanEdges`** | **`NoDanglingEdges`** | `\A e \in edgeRows : e.src \in idMap /\ e.dst \in idMap /\ e.src \in committedNodeBatches /\ e.dst \in committedNodeBatches`。コミットされたすべてのエッジの始点・終点は、必ず `pgt_meta.id_map` および `<storage_schema>.nodes` に存在します。 |
| **`NoUncompactedDeltaOnVerify`** | **`NoUncompactedDeltaOnVerify`** | `(state \in {"VERIFIED", "PUBLISHED"}) => (adjDeltaCount = 0)`。`<storage_schema>._adj_delta` に未コンパクション行が残っている状態では、決して `VERIFIED` や `PUBLISHED` に遷移できません。 |
| **`PublishedImpliesVerified`** | **`PublishedImpliesVerified`** | `(state = "PUBLISHED") => (verifiedEpoch = epoch /\ committedNodeBatches = NodeBatches /\ committedEdgeBatches = EdgeBatches /\ adjDeltaCount = 0)`。全ノード・全エッジのコミット、`_adj_delta` の完全コンパクション、および **現在の `epoch`** での `verify` 合格が揃わない限り、シャドウグラフは決して本番公開されません。 |
| **`AtomicBatchCursorConsistency`** | **`TypeOK` + `NoDuplicateNodes` (`idMap = committedNodeBatches`)** | `CommitNodeBatch` と `CommitEdgeBatch` はターゲットテーブル、`pgt_meta.id_map`、`pgt_meta.batch_log`、および `pgt_meta.migration_job` のカーソルを単一 PostgreSQL トランザクション内で更新するため、クラッシュ前後で物理行と台帳カーソルの整合性が常に保たれます。 |

---

## 4. ローカルおよび CI での形式検証の実行方法

### 前提条件

[`elan`](https://github.com/leanprover/elan)（または Homebrew の `brew install elan-init`）を用いて **Lean 4** をインストールします。`formal/Migration.lean` は Lean 4 標準プレリュードのみを使用しており、外部 Lake パッケージのダウンロードは不要です。

### Lean 4 証明チェッカの実行

リポジトリルートから以下のコマンドを実行します。

```bash
# Makefile 経由で実行 (`lean formal/Migration.lean`)
make formal

# または Lean 4 コンパイラを直接実行
lean formal/Migration.lean
```

すべての定理が検証されると、出力なしで終了コード `0` が返ります。

### `sorry` 公理ゼロの確認

CI およびリリース前チェックでは、`lean formal/Migration.lean` の成功に加えて、`formal/Migration.lean` 内に `sorry` や `axiom` が存在しないことを検証します。

```bash
lean formal/Migration.lean && ! grep -nE '\b(sorry|axiom)\b' formal/Migration.lean
```

### 全ユニットテスト＋形式検証の一括実行

```bash
make check
```

`make check` は以下を順番に実行します。
1. `go test ./...`（`internal/model`、`internal/source/csv`、`internal/source/age`、`internal/source/cosmos` 等の全 Go ユニットテスト）
2. `lean formal/Migration.lean`（Lean 4 による全機械検証証明）
