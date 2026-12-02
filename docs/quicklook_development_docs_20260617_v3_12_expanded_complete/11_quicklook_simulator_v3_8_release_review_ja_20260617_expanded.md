
# Quicklook Simulator v3.8 release review（expanded）

## 概要

v3.8 は、v3.5 で追加した RadioPointing / repeat / Skydip / Direct local / rsync source mode を保持しつつ、v3.6/v3.7で発生した replay 周辺の後退を修正した基準版である。

## v3.5 から v3.8 までの変更履歴

### v3.5

- RadioPointing scan / point を追加。
- Repeat accumulation scope を追加。
- Skydip runtime command を追加。
- Direct local / rsync mirror を追加。

### v3.6

- Replay 中に menu/product selection が効きにくい問題を修正。
- heavy redraw と light replay frame を分離。
- pointerdown / focus で即 pause するようにした。

### v3.7

- Replay speed の体感低下を解決しようとして wall-clock clock を導入。
- しかし実装上、必要な clock 変数が未定義のままになり、Play しても動かない後退を起こした。

### v3.8

- 未定義 replay clock 変数を修正。
- timer callback を実行して state.t が進むことを検証に追加。
- Pause 後に state.t が止まること、再Playで進むことを検証に追加。

## 検証結果

v3.8 source に含まれる `run_all_checks.sh` を実行し、以下を確認した。

- syntax check
- static checks
- v3.5 mode logic checks
- status checks
- replay pause checks
- data source checks
- interaction responsiveness checks
- replay speed checks
- replay advancement checks

特に replay advancement は、Play ボタンで timer が作られるだけではなく、callback 実行で state.t が進むことを確認する。

## 残る注意点

v3.8 は simulator であり real XFFTS decoder ではない。今後は synthetic observation builder を file-based complete-record adapter に差し替える。UI側の semantics は v3.8 を基準に維持する。
