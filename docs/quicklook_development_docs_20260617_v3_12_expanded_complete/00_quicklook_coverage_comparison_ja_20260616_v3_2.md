# Quicklook v3.2 coverage comparison / 旧資料との差分確認

## 0. 結論

v3.1 を **旧 master plan 群の完全な置き換え**として扱うのは不十分である。
理由は、v3.1 は v2.24 UI に基づく実装判断を短く整理したものであり、旧 `necst_quicklook_development_master_plan_ja_20260614.md` および同時期の各文書に含まれていた以下の情報を圧縮していたためである。

- 検討経緯と、なぜ複雑になったか。
- 既存 md ファイルの扱い。
- 対象コードリポジトリの範囲。
- MVP v1 / v1.5 / v2 の段階分け。
- offline prototype の目的と合格条件。
- analysis-side module 分割案。
- 実装チケット案。
- 未決事項の一覧。

そのため v3.2 では、**旧資料を reference として全て残しつつ、最新版の UI / data source / record.toml / rsync 方針を上位の current spec として追加する**構成に変更した。

## 1. 文書量の比較

| 文書 | 役割 | 行数の目安 | 判定 |
|---|---:|---:|---|
| `necst_quicklook_development_master_plan_ja_20260614.md` | 初期 master plan | 約1264行 | reference として必ず保持 |
| v3.1 主要 handover | 最新要点 | 約260行 | 要点としては有用だが完全置換には短すぎる |
| v3.2 expanded master | 旧 master + 最新差分 | 旧 master を包含 | 完全版の入口文書 |

## 2. 旧 master plan の主要項目と v3.2 での扱い

| 旧項目 | v3.2での扱い |
|---|---|
| いま複雑になっている理由 | expanded master に保持。UI試作 v2.10--v2.24 の失敗/修正履歴も追加。 |
| 既存 md ファイルの扱い | reference legacy folder を設け、旧文書を削除しない。 |
| 対象コードの特定 | expanded master に保持。producer/viewer/resolver/sync service の分担を追加。 |
| 最小出力 | v2.24 UIに合わせて update。TP/raw reference と calibrated spectra の分離を追加。 |
| User Output Contract | current data contract へ統合し、legacy版も保持。 |
| MVP scope | roadmap と expanded master に保持。 |
| Data Contract | current spec と legacy data contract の両方を保持。 |
| Offline prototype | acceptance / roadmap に保持。 |
| Analysis-side implementation | expanded master に再掲。 |
| Sync/deployment | rsync/direct local の最新版へ更新。 |
| Observation metadata | record.toml quicklook section として具体化。 |
| Spectrometer QuicklookProducer | 分光計PC直接実行 / compact output producer として更新。 |
| Acceptance Test Plan | v3.2 validation plan と legacy test plan を両方保持。 |
| 実装チケット | expanded master と roadmap に再掲。 |
| 未決事項 | updated unresolved list として再掲。 |

## 3. v3.1で落ちていた可能性がある重要情報

### 3.1 旧資料の背景説明

旧資料には「なぜ raw data viewer ではなく compact quicklook output が必要なのか」「観測中にやらないこと」など、実装者の判断に効く背景があった。v3.1 ではこの文脈が短くなりすぎていた。

### 3.2 実装対象リポジトリ

旧 master plan は `necst`, `neclib`, `necst-msgs`, `necstdb`, `xfftspy`, converter/analysis 側を明示していた。v3.1 では producer/viewer という抽象名に寄せたため、具体的なコード探索の手掛かりが弱くなっていた。

### 3.3 段階導入の細かさ

旧 master plan の MVP v1 / v1.5 / v2 の切り方は残す価値がある。v3.2 では、これを v2.24 UI検討後の段階計画として更新した。

### 3.4 未決事項

旧資料の未決事項は削らず、最新版の未決事項に変換して保持する。

## 4. v3.2の採用方針

- **実装者が最初に読む:** `01_necst_quicklook_development_master_plan_ja_20260616_v3_2_expanded.md`
- **UI/data interface を見る:** `current_specs/02_quicklook_ui_and_data_contract_ja_20260616_v3_2.md`
- **record.toml拡張を見る:** `current_specs/03_quicklook_record_toml_extension_proposal_ja_20260616_v3_2.md`
- **rsync/Direct local を見る:** `current_specs/04_quicklook_data_source_and_rsync_strategy_ja_20260616_v3_2.md`
- **旧検討経緯を確認する:** `90_reference_legacy_20260613_20260615/`

## 5. 最終判断

v3.1 の量が少ないことへの懸念は妥当である。
**v3.2 では旧資料を消さず、最新版の決定事項を上位に置き、旧 master plan の情報量を保持する構成にした。**
