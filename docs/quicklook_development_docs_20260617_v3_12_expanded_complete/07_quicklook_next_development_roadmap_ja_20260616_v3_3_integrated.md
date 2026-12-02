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

# Quicklook 次段階開発ロードマップ v3.2

作成日: 2026-06-16

---

## Phase 0: UI review / 仕様固定

入力:

```text
quicklook_web_simulator_v2_24_source.zip
本資料セット v3.2
```

作業:

```text
- 観測者視点で v2.24 UI をレビューする。
- パネル配置、用語、status意味、sync表示を修正する。
- record.toml quicklook section を最小仕様として承認する。
```

出力:

```text
UI freeze document
record.toml quicklook schema v1
```

---

## Phase 1: Offline resolver/producer prototype

作業:

```text
- lo_profile + recording_window + quicklook section から product_catalog を生成。
- quicklook_config_resolved.json を生成。
- raw/sample data から TP chunk と spectra current/running mean を生成。
- data contract v3.2 の directory を出力。
```

合格条件:

```text
- 23 products が正しく出る。
- 13CO/C18O multi-window が正しく product 分離される。
- TP/RMS range が product ごとに channel range に解決される。
```

---

## Phase 2: Viewer prototype

作業:

```text
- v2.24 simulator の UI を、静的 simulation ではなく data contract reader に接続する。
- Direct local / rsync mirror の available data model を実装。
- incomplete tail / missing chunks / stale sync を表示する。
```

合格条件:

```text
- data source mode を切り替えても UI が破綻しない。
- sync lag と product warning が分離される。
- OBSMODEとTPの時間軸が常に一致する。
```

---

## Phase 3: 分光計PC safe-mode producer

作業:

```text
- 分光計PC上で QuicklookProducer を低優先度で実行。
- raw file を cursor 方式で追記分だけ読む。
- complete record only。
- heavy analysis なし。
```

合格条件:

```text
- XFFTS data acquisition に影響しない。
- CPU/I/O負荷が許容範囲。
- producer停止時も観測取得が継続する。
```

---

## Phase 4: rsync mirror 実地試験

作業:

```text
- 解析PCから compact quicklook output を rsync pull。
- 1 s / 2 s / 5 s / 10 s interval を比較。
- burst / network delay / rsync failure を試験。
- mirror_status.json を生成して viewer に読ませる。
```

合格条件:

```text
- sync lag 表示が妥当。
- stale/disconnected 判定が分かりやすい。
- Product status が sync問題で誤warnにならない。
```

---

## Phase 5: 運用統合

作業:

```text
- NECST console/progress との起動導線を決める。
- record.toml quicklook section の観測者向け説明を書く。
- 典型観測モード PSW/Grid/OTF/RSky/Skydip/Radio pointing の最小表示を確認。
- Direct local / rsync mirror の運用手順を観測所マニュアル化する。
```


# v3.3追加: 実装チケット再整理

## Ticket 1: ProductCatalogResolver
NANTEN2例で23 productsを再現する。

## Ticket 2: QuicklookConfigResolver
record.toml quicklook sectionをresolved configへ変換する。

## Ticket 3: Offline Accumulator
complete record only, TP cache, current spectrum, running average。

## Ticket 4: Viewer接続
v2.24 UIを実data contractへ接続する。

## Ticket 5: Spectrometer PC safe producer
分光計PC上で低負荷に動作。

## Ticket 6: Compact rsync pull
解析PCでmirrorし、sync statusを表示。

## Ticket 7: Field acceptance
長時間OTF/Grid、rsync停止/再開、product欠損、status回帰。


## v3.4 Roadmap追加

次のUI/simulator更新では、v2.25以降として以下を追加する。

1. Radio pointing scenario
   - `RADIO_POINTING_SCAN`
   - `RADIO_POINTING_POINT`
   - pointing fit panel
2. Repeat scenario
   - `repeat_count > 1`
   - current_repeat / all_repeats 切替
   - repeat boundary表示
3. Skydip scenario
   - elevation/airmass sequence
   - sky temperature or normalized TP vs airmass
   - rough tau fit and residual display

これらはv2.24 UIのDirect local/rsync/data time設計を維持したまま追加する。
