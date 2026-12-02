# v3.3 統合方針

## v3.12 最新基準としての統合事項（2026-06-17）

この文書は、旧 v3.3 / v3.5 / v3.8 expanded complete の本文を削らずに保持したうえで、Quicklook Simulator v3.12 を現時点の最新UI基準として統合したものである。今回の更新では、単に末尾に差分を付けるのではなく、次の開発で迷わないように、現時点で採用する挙動、採用しない挙動、検証済みの不具合再発防止条件を上位文書内に明示する。

現時点の最新版は `quicklook_web_simulator_v3_12_release_source.zip` であり、本パッケージ内では `reference_quicklook_web_simulator_v3_12_release_source.zip` として同梱し、さらに `reference/quicklook_web_simulator_v3_12_release/` に展開済みソースを保持する。旧 v3.8 simulator も履歴参照として保持するが、今後のUI検討・実装レビューでは v3.12 を基準とする。

v3.12 までの重要な判断は以下である。

- v3.9 の long 観測向け cache 改善は採用する。
- v3.10 の staged all-product update は、観測者視点で遅すぎるため不採用とする。
- v3.11 は v3.9 ベースへ戻した安定版であり、v3.10 の `spectraBundlePartial` / `STAGED_*` 系は削除する。
- v3.12 では `pause on product click` の意味を明確化し、チェック有無が実際の product selection 挙動に反映されるよう修正した。
- `pause on product click` は product selection 専用のUI設定であり、科学データ処理、recording window、QuicklookProducer、XFFTS reader には影響しない。
- scenario / TP scale / range / time slider 等の観測状態や解析条件を変える操作は、replay 中には安全のため pause する。
- product dropdown / thumbnail / Product status row の選択は、`pause on product click` が ON のときだけ pause する。OFF のときは replay を継続したまま選択 product だけを切り替える。

v3.12 の検証では、`node --check app.js`, `run_all_checks.sh`, `run_product_pause_option_checks.js`, `run_performance_checks_v39.js` を通している。特に `run_product_pause_option_checks.js` では、チェックON/OFFそれぞれで product selection が pause するかどうかを検証している。



## v3.12以降の開発方針

v3.12以降は、v3.10のような中途半端なstaged UI更新ではなく、以下の方向で改善する。

1. 実XFFTS reader / complete-record adapterを設計する。
2. QuicklookProducer側で current spectrum / all average / TP bin / status summary を事前計算する。
3. ViewerはProducer outputを描画するだけに近づける。
4. long観測後半jumpのall-product catch-upは、WorkerまたはProducer precomputeへ逃がす。
5. `pause on product click` のようなViewer preferenceはViewer側設定として保持し、record TOMLへ混ぜない。

v3.12時点の未解決課題は、all-product catch-upがまだ数秒級で重いことである。ただし、v3.10のように順次更新で観測者を待たせる方式は採用しない。次に実装するなら、Worker化またはProducer precomputeでUIスレッドを止めない方向に進む。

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
