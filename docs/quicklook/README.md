# NECST Quicklook (Reference Web Simulator & Design Docs)

NECST/XFFTS Quicklook の参照用 Web シミュレータ（v3.12）および主要設計ドキュメントです。

> **Note**
> 本番の実装（Producer / rsync mirror / Viewer）は `necst/quicklook/` にあります。使い方と設計書からの変更点は [implementation_ja.md](implementation_ja.md) を参照してください。参照用 UI シミュレータ（v3.12）はそのまま残しています。

## 配置構成

- **`bin/quicklook-demo.py`**: 参照用 Web シミュレータを起動するスタンドアロン HTTP サーバー
- **`necst/web/quicklook_simulator/`**: Web シミュレータ本体（`index.html`, `app.js`, `style.css`）および検証スクリプト一式
- **`docs/quicklook/`**: 最新の主要設計ドキュメント（v3.12 基準）

## シミュレータの起動方法

```bash
python3 bin/quicklook-demo.py --open
```

デフォルトでは `http://127.0.0.1:8093/` で起動します（`--host`, `--port` で変更可能）。

## 主要設計ドキュメント

- [implementation_ja.md](implementation_ja.md) — 本実装（Phase 1〜5）の構成・使い方・設計書からの変更点

- [master_plan_ja.md](master_plan_ja.md) — Quicklook 開発マスタープラン
- [ui_and_data_contract_ja.md](ui_and_data_contract_ja.md) — UI 仕様およびデータ契約
- [record_toml_extension_ja.md](record_toml_extension_ja.md) — `record.toml` 拡張提案
- [data_source_and_rsync_strategy_ja.md](data_source_and_rsync_strategy_ja.md) — データソースと rsync 戦略
- [acceptance_validation_plan_ja.md](acceptance_validation_plan_ja.md) — 受入検証計画
- [next_development_roadmap_ja.md](next_development_roadmap_ja.md) — 次期開発ロードマップ
- [xffts_reader_and_producer_boundary_ja.md](xffts_reader_and_producer_boundary_ja.md) — XFFTS reader と QuicklookProducer の責務境界
