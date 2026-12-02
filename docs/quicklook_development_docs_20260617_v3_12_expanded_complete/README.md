
# Quicklook development documents 20260617 v3.12 expanded complete

このパッケージは、`quicklook_development_docs_20260617_v3_8_expanded_complete.zip` をベースに、Quicklook Simulator v3.12 を最新版として統合した開発資料である。

前回の更新で情報落ちがあったため、この版では旧 v3.8 expanded complete の文書を削除せず保持し、新しい v3.12 版の上位文書を追加した。次の開発で参照すべき基準は、ファイル名に `v3_12_expanded_integrated` を含む文書である。

## 現在の最新版

- Simulator: `reference_quicklook_web_simulator_v3_12_release_source.zip`
- 展開済みSimulator: `reference/quicklook_web_simulator_v3_12_release/`
- 最新UI基準: v3.12

## 最新主要文書

- `01_necst_quicklook_development_master_plan_ja_20260617_v3_12_expanded_integrated.md`
- `02_quicklook_ui_and_data_contract_ja_20260617_v3_12_expanded_integrated.md`
- `03_quicklook_record_toml_extension_proposal_ja_20260617_v3_12_expanded_integrated.md`
- `04_quicklook_data_source_and_rsync_strategy_ja_20260617_v3_12_expanded_integrated.md`
- `06_quicklook_acceptance_validation_plan_ja_20260617_v3_12_expanded_integrated.md`
- `07_quicklook_next_development_roadmap_ja_20260617_v3_12_expanded_integrated.md`
- `11_quicklook_simulator_v3_12_release_review_ja_20260617_expanded.md`
- `12_quicklook_xffts_reader_and_producer_boundary_ja_20260617_v3_12_expanded.md`
- `13_quicklook_v3_9_to_v3_12_regression_history_ja_20260617.md`

## v3.12で特に反映したこと

- `pause on product click` が実際に効くように修正。
- checkbox ON/OFFでproduct selection時のpause挙動が変わることをUI contractとacceptanceへ追加。
- v3.10 staged update は不採用であることを明記。
- v3.11はv3.9ベースへ戻した安定版であることを明記。
- Viewer preferenceをrecord TOMLへ入れない方針を明記。
- XFFTS recorder / QuicklookProducer / Viewer の責務分離を維持。

## 履歴文書

旧 v3.8 expanded complete の文書は情報落ち防止のため保持している。旧文書は履歴・比較用であり、次の実装基準は v3.12文書である。

---

## Previous README retained for history

# Quicklook development docs 20260617 v3.8 expanded complete

このパッケージは、`quicklook_development_docs_20260616_v3_3_integrated_complete.zip` および v3.5 までの長文統合資料を短く要約せず、v3.8 simulator の実装・後退修正・検証結果を主要文書へ統合した expanded complete 版である。

## 重要な方針

- v3.3/v3.5 の長文設計本文を削らない。
- v3.8 の変更を別紙追記だけにせず、主要文書の先頭と末尾に統合する。
- simulator v3.8 を最新版として同梱する。
- XFFTS recorder と QuicklookProducer の境界を明確化する。
- Skydip は `.obs` 観測指示書を使わない runtime command として扱う。
- Replay は timer生成だけでなく tick実行・時刻進行まで検証する。

## 主要な最新版文書

- `01_necst_quicklook_development_master_plan_ja_20260617_v3_8_expanded_integrated.md`
- `02_quicklook_ui_and_data_contract_ja_20260617_v3_8_expanded_integrated.md`
- `03_quicklook_record_toml_extension_proposal_ja_20260617_v3_8_expanded_integrated.md`
- `04_quicklook_data_source_and_rsync_strategy_ja_20260617_v3_8_expanded_integrated.md`
- `06_quicklook_acceptance_validation_plan_ja_20260617_v3_8_expanded_integrated.md`
- `11_quicklook_simulator_v3_8_release_review_ja_20260617_expanded.md`
- `12_quicklook_xffts_reader_and_producer_boundary_ja_20260617_v3_8_expanded.md`

## 参照として残す旧文書

v3.5/v3.3 の原文も削除せず残している。これにより、過去の判断理由や旧 heading を辿ることができる。

## 同梱 simulator

- `reference_quicklook_web_simulator_v3_8_release_source.zip`
- `reference/quicklook_web_simulator_v3_8_release/`

## 検証

`validation_report_v3_8_expanded_complete.json` に以下を記録している。

- zip integrity
- 文書量比較
- v3.8 simulator `run_all_checks.sh`
- 主要ファイル存在確認
- 重要語句存在確認
