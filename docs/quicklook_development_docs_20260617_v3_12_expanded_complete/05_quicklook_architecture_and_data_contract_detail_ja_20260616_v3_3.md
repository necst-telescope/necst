# v3.3 統合方針

この v3.3 は、旧関連書類を「保管」するだけではなく、旧資料にあった実装判断・MVP分割・data contract・sync・acceptance・未決事項を、v2.24 UI案、Direct local/rsync両対応、record.toml quicklook section へ統合した基準版である。

実装者は、旧資料を読む前にこの v3.3 の上位文書を読む。旧資料と v3.3 が矛盾する場合は、v3.3 の次の判断を優先する。

```text
- plot/status/spectra は observed time ではなく available complete record time で更新する。
- Direct local と rsync mirror は同じ reader/producer abstraction で扱う。
- TP/OBSMODE/selected TP は同じ時間軸・plot marginを共有する。
- spectrum は completed unit ごとに更新し、TP dump更新と混同しない。
- current spectrum と all completed average は同じ completed spectra 群から作る。
- product = stream_id × recording window。native channel / saved channel / preview points を分離する。
- quicklook用のTP/RMS速度範囲は record.toml の quicklook section に簡潔に置く。
- Product status と Sync status を混ぜない。
- 分光計PC負荷を最小化し、compact quicklook output の pull rsync を最推奨にする。
```

# Quicklook Architecture / Data Contract Detail v3.3

## 0. 結論

旧 `quicklook_data_contract_v1.md` と `necst_xffts_quicklook_realistic_implementation_plan_ja_20260613.md` の内容を、実装単位へ再整理する。

## 1. Component boundary

```text
ProductCatalogResolver
QuicklookConfigResolver
QuicklookReader
QuicklookAccumulator
QuicklookProducer
SyncAgent
QuicklookViewer / Web service
QuickAnalysisRunner
```

## 2. ProductCatalogResolver

入力は lo_profile, record.toml, quicklook section。出力は product_catalog と quicklook_config_resolved。product_idは `<stream_id>__<window_id>`。

## 3. QuicklookReader

Direct localでもrsync mirrorでも同じinterfaceを使う。

```python
for batch in reader.iter_complete_records():
    accumulator.update(batch)
```

不完全末尾はreader内に残し、次回に再評価する。

## 4. QuicklookAccumulator

保持する内部状態は、TP cache、current spectrum、running average、product status。全履歴全chを保持しない。

## 5. QuicklookProducer

分光計PCで動く場合は低負荷を最優先する。atomic writeでcompact outputを出す。producer停止はrecorder停止につながってはいけない。

## 6. Viewer / Web service

NPZをブラウザが直接読めない場合は小型Python serviceを標準にしてよい。完全static化を目的化しない。

## 7. Data contract最低構成

```text
current_session.json
sessions/<session_id>/manifest.json
sessions/<session_id>/product_catalog.json
sessions/<session_id>/quicklook_config_resolved.json
sessions/<session_id>/latest/product_latest.npz
sessions/<session_id>/latest/product_cumulative.npz
sessions/<session_id>/latest/product_status.json
sessions/<session_id>/timeseries/tp_chunk_*.npz
sessions/<session_id>/flags/{started,running,completed,failed}
```

## 8. Atomic write

Mutable latest fileは tmp書き込み後 rename。viewerはschema_versionとcomplete flagを確認する。

## 9. Repository mapping

| repository | 主な作業 |
|---|---|
| necst | 観測metadata/record設定/console-progress連携 |
| neclib | XFFTS reader/record complete metadata |
| necst-msgs | 必要時のstatus msg拡張 |
| necstdb | raw DB/record metadata解決 |
| xfftspy | raw reader低負荷化 |
| analysis package | resolver/accumulator/viewer/quick analysis |
