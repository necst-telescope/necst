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



## v3.12とData source / rsync方針の関係

v3.12の `pause on product click` 修正はViewer内の操作仕様であり、Direct local / rsync mirror のデータ供給方式には影響しない。分光計PC direct local でも、解析PC rsync mirror でも、product selection は描画対象を変えるだけであり、QuicklookProducer の読み取りやrsyncを止めてはいけない。

実機構成では、以下を維持する。

- Direct local: `observed_time_sec = available_time_sec`, sync lag = 0。
- rsync mirror: `available_time_sec <= observed_time_sec`。Viewerはavailable complete recordsだけを描く。
- product warning と sync status は分離する。
- product selection はViewer stateであり、data source stateではない。

v3.12で確認したproduct selection挙動は、実機Viewerでも維持すべきである。rsync lagがある状態でproductを切り替えても、Viewerはそのproductのavailable dataまでを表示するだけで、Producerやrsyncの状態を変更しない。


# XFFTS reader / QuicklookProducer boundary（expanded v3.8）

## 結論

QuicklookProducer は XFFTS データを「取得」しない。XFFTS データ取得は XFFTS recorder の責務である。Producer は保存済みまたは追記中の complete record を read-only に読む sidecar である。

## なぜ分けるか

分光計PCではデータ取りこぼしが最も避けるべき障害である。Quicklook は品質確認に重要だが、Quicklook が落ちても観測は継続すべきである。そのため、Quicklook を recorder の critical path に入れない。

## Producer の動作

```text
previous_cursor を読む
file state を確認する
new bytes / records だけ読む
complete record だけ decode する
incomplete tail は保留する
TP cache を append する
completed spectrum unit を作る
running mean を更新する
compact output を書く
sleep / yield する
```

## 禁止事項

- XFFTS server に制御 command を送る。
- recorder の書き込みファイルを lock する。
- 毎回全履歴を読み直す。
- 平均スペクトルを毎回全履歴から再計算する。
- spectra 全体を ROS topic に高頻度で流す。

## 実機試験

最初の試験では、recorder 単独運用と recorder+producer 運用を比較する。

見るべき指標は以下である。

- dropped spectra
- timestamp gap
- recorder warning
- file growth continuity
- CPU load
- disk wait
- Producer lag
- incomplete tail count
- processed record count
