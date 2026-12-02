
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
