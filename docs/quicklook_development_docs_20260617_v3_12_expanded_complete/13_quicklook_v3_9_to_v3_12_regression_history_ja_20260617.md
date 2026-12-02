
# v3.9〜v3.12 regression history and current baseline

## v3.9

long観測向けにTP prefix sum、running mean cache、current spectrum cache、preview velocity-axis cacheを導入した。通常replayとselected product表示は改善したが、long後半へcold jumpしたときのall-product catch-upはまだ重い。

## v3.10

selected product優先とall-product staged updateを試した。しかし、段階更新が遅すぎ、観測者が全productの状態を実用的な時間で把握できないため不採用とした。`spectraBundlePartial` / `STAGED_*` 系は今後復活させない。

## v3.11

v3.9ベースへ戻した安定版。v3.10 staged pathを削除し、v3.8/v3.9のreplay・cache・TP高速化を維持した。

## v3.12

`pause on product click` チェックボックスが実際に効かない不具合を修正した。product selectionはcheckbox ON/OFFに従い、その他controlは安全のためreplayを停止する。

## 現在の基準

今後の開発基準は v3.12 とする。ただし、実データ接続はまだ含まれていない。実機接続では、XFFTS recorderがデータ取得を行い、QuicklookProducerはcomplete recordをread-onlyで読むsidecarとして実装する。
