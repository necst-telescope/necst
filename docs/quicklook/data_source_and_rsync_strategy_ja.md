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

<!-- This v3.8 expanded file preserves the full v3.5/v3.3 integrated body and integrates v3.8 changes inline at the top and end. -->

# 04 quicklook data source and rsync strategy ja 20260617 v3 8 expanded integrated



# v3.8 data source / rsync / direct local 統合更新

## Direct local と rsync mirror

v3.8 simulator では、QuicklookViewer は source mode を切替えて observed time と available data time の関係を確認できる。

- Direct local / spectrometer PC: available data time = observed time
- rsync every 1 s / 5 s / 10 s: available data time が遅れる
- bursty rsync: deterministic jitter/stall を含む

この分離は実装上重要である。Direct local でも追記中ファイルを読む以上、complete record only は必要である。rsync mirror ではさらに incomplete copy / delayed copy / stale copy を考える必要がある。

## 推奨実装

最も安全なのは、分光計PC上で QuicklookProducer が compact quicklook output を生成し、解析PCがその compact output を pull rsync する構成である。

```text
XFFTS recorder → raw/record data
QuicklookProducer → compact quicklook output
analysis PC rsync pull → mirror
QuicklookViewer → mirror
```

raw append file をそのまま高頻度 rsync する構成は暫定 fallback とする。NFS は、分光計PC側のI/O待ちや障害伝播を避けるため、初期推奨にはしない。

## XFFTS reader boundary

QuicklookProducer はデータを取得しない。データ取得は XFFTS recorder の役割である。Producer は read-only sidecar として complete records を読む。

実装時には以下を必須とする。

- offset / record index cursor を持つ
- file shrink / inode change / rotation を検出する
- incomplete tail を処理しない
- 1 loop あたりの処理上限を持つ
- nice / ionice / CPUQuota で低優先度化する
- sync lag と product warning を分離する


---

# Preserved integrated body from v3.5/v3.3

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

# Quicklook data source / rsync 戦略 v3.2

作成日: 2026-06-16

---

## 0. 結論

Quicklook に最も適切な同期方式は、次の優先順で考える。

```text
第1案: 分光計PCで軽量 QuicklookProducer を動かし、compact quicklook output を解析PCへ rsync pull する。
第2案: 分光計PCで Direct local Quicklook を動かす。ただし低優先度・complete record only・重解析禁止。
第3案: raw append file を解析PCへ rsync し、解析PC側で append-safe reader を動かす。
```

基本推奨は **第1案** である。raw巨大ファイルを頻繁に同期せず、分光計PCでは軽量・逐次処理だけを行うため、観測取得への影響が最も小さい。

---

## 1. 比較

|方式|長所|短所|推奨度|
|---|---|---|---|
|QuicklookProducer on spectrometer + compact rsync|raw全体を同期しない。解析PCは小さいquicklook出力だけ読む。|Producer実装が必要。|最推奨|
|Direct local on spectrometer|rsync lag がない。構成が単純。|分光計PCのCPU/I/O/ブラウザ負荷に注意。|保守運用なら可|
|Raw rsync to analysis PC|解析PCでreader/producerを動かせる。|raw追記ファイル同期・incomplete tail・帯域に注意。|暫定可|
|NFS mount|実装は簡単。|解析PCの読み方次第で分光計PCに負荷が戻る。ネットワーク断に弱い。|原則非推奨|

---

## 2. 推奨方式: compact quicklook output の rsync pull

### 2.1 方針

```text
分光計PC:
  raw append file
  -> QuicklookProducer
  -> quicklook_root/sessions/<session_id>/...

解析PC:
  rsync pull quicklook_root
  -> mirror_root
  -> QuicklookViewer
```

QuicklookProducer が行う処理は軽量に限定する。

```text
- complete record 検出
- TP 算出
- completed ON/OTF window spectrum の current / running mean 更新
- product status の簡易評価
- small JSON / immutable binary chunk 出力
```

行わない処理:

```text
- full gridding
- SDFITS full conversion
- 重い baseline fitting
- 全履歴再計算
```

### 2.2 rsync 方向

解析PCから分光計PCへ **pull** するのを推奨する。

理由:

```text
- 分光計PC側に周期rsyncジョブを増やさなくてよい。
- 解析PC側で同期間隔・停止・ログ管理を制御しやすい。
- 分光計PC側の rsync は ssh 経由で必要時だけ起動する。
```

---

## 3. rsync 対象

推奨対象:

```text
current_session.json
source_status.json
sessions/<session_id>/manifest.json
sessions/<session_id>/product_catalog.json
sessions/<session_id>/quicklook_config_resolved.json
sessions/<session_id>/producer_status.json
sessions/<session_id>/latest/
sessions/<session_id>/timeseries/*.npz
sessions/<session_id>/spectra/*.npz
sessions/<session_id>/flags/
```

解析PCローカルで生成するため rsync対象にしないもの:

```text
mirror_status.json
rsync log
viewer cache
```

避けたい対象:

```text
raw huge append file を毎秒同期
一時ファイル *.tmp
未完成 chunk
ブラウザキャッシュ
debug dump
```

---

## 4. rsync オプション方針

### 4.1 compact quicklook output の場合

active観測中は、削除同期を基本的に避ける。古いsession削除は別cleanupで行う。

```bash
rsync -a \
  --delay-updates \
  --partial-dir=.rsync-partial \
  --timeout=20 \
  --contimeout=5 \
  --exclude='*.tmp' \
  --exclude='.rsync-partial/' \
  spectrometer:/data/xffts_quicklook/ \
  /data/xffts_quicklook_mirror/
```

意味:

```text
-a                  時刻・permission を保って同期。
--delay-updates     更新ファイルを最後にまとめて反映。
--partial-dir       転送途中の断片を通常pathに出さない。
--timeout           ハング検出。
--exclude='*.tmp'   producer が書き込み中の一時ファイルを読まない。
```

`--delete-delay` は active観測中には原則使わない。使う場合は、観測終了後の cleanup や mirror再構築時に限定する。

### 4.2 raw append file を同期する暫定案

raw append file を同期する場合は、Quicklook reader が必ず complete record only で読む。

```text
- reader_cursor を byte offset / record index で持つ。
- ファイル末尾の incomplete record は処理しない。
- ファイルサイズが前回より小さくなったら rotation/reset と判断する。
- source/destination のmtimeだけで完了判断しない。
- rsyncのatomicityに依存しない。
```

---

## 5. 負荷低減

分光計PC側で Producer を動かす場合:

```text
- raw file を先頭から再走査しない。
- reader_cursor以降を順次読む。
- complete recordだけ処理する。
- CPU/I/O優先度を下げる。
- 出力chunkは小さく、atomic renameする。
```

rsyncで remote rsync を低優先度にできる場合:

```bash
rsync -a \
  --rsync-path='nice -n 19 rsync' \
  spectrometer:/data/xffts_quicklook/ \
  /data/xffts_quicklook_mirror/
```

`ionice` は環境依存なので、使える場合だけ追加する。

---

## 6. systemd timer 例

解析PC上で 2--5 s 間隔から試す。

```text
quicklook-rsync.timer -> quicklook-rsync.service -> scripts/quicklook_rsync_pull_example.sh
```

同期間隔の目安:

```text
1 s: ほぼ live。ssh/rsync起動回数とログ量に注意。
2--5 s: 推奨開始点。
10 s: QCとしては遅いが安定確認にはよい。
```

---

## 7. Sync status 表示

Quicklook UI は次を出す。

```text
Data source: direct local / rsync 1s / rsync 5s / rsync bursty
Observed time: 観測シーケンス上の時刻
Available data: 読める complete record の時刻
Sync lag: observed - available
Sync state: live / delayed / stale / disconnected
```

判定例:

```text
live: sync_lag_sec < 2.5 * expected_sync_interval

delayed: 2.5 * interval <= lag < 4 * interval

stale: lag >= 4 * interval or no update for configured timeout

disconnected: last_sync_exit_code != 0 または一定時間更新なし
```

Product status とは混ぜない。

---

## 8. Direct local mode の注意

分光計PCで直接動かす場合でも、以下を守る。

```text
- raw file を先頭から再走査しない。
- reader_cursor 以降だけ読む。
- incomplete tail を読まない。
- full gridding / full conversion をしない。
- CPU/I/O優先度を下げる。
- browser描画が重い場合は、viewerを別PCブラウザから開く。
```

Direct local は rsync lag がない利点があるが、分光計PCのデータ取得を妨げてはいけない。

---

## 9. 最終推奨

初期実装は次を推奨する。

```text
1. Offline prototype で data contract を生成する。
2. 分光計PCで QuicklookProducer only を低優先度実行する試験を行う。
3. 解析PCから compact output を rsync pull する。
4. Viewer は解析PCまたは別PCブラウザで見る。
5. Direct local は保守・切り分け用に残す。
```


# v3.3追加: 最終推奨rsync方式

## 1. 最推奨

分光計PCでは raw追記ファイルを直接大きく同期するのではなく、軽量 QuicklookProducer が compact quicklook output を生成する。解析PCはこれを pull rsync する。

```text
raw append -> producer -> compact latest/chunk/status -> rsync pull -> viewer
```

## 2. raw append rsync fallback

暫定運用としてraw append fileをrsyncする場合でも、readerは reader_cursor と record_size を使い、incomplete tailを読まない。active sessionでは `--delete` を使わない。

## 3. Direct local

分光計PCで直接動かす可能性もあるため、Direct local mode は正式対応とする。ただしviewerを重くしない。分光計PCではproducer中心、viewerは解析PCでもよい。

## 4. NFS

NFSは解析PCの読み込みが分光計PCI/Oへ直接影響し得るため、Quicklook標準案にはしない。検証目的のみ。


---

# v3.8 implementation notes appended for traceability



# v3.8 data source / rsync / direct local 統合更新

## Direct local と rsync mirror

v3.8 simulator では、QuicklookViewer は source mode を切替えて observed time と available data time の関係を確認できる。

- Direct local / spectrometer PC: available data time = observed time
- rsync every 1 s / 5 s / 10 s: available data time が遅れる
- bursty rsync: deterministic jitter/stall を含む

この分離は実装上重要である。Direct local でも追記中ファイルを読む以上、complete record only は必要である。rsync mirror ではさらに incomplete copy / delayed copy / stale copy を考える必要がある。

## 推奨実装

最も安全なのは、分光計PC上で QuicklookProducer が compact quicklook output を生成し、解析PCがその compact output を pull rsync する構成である。

```text
XFFTS recorder → raw/record data
QuicklookProducer → compact quicklook output
analysis PC rsync pull → mirror
QuicklookViewer → mirror
```

raw append file をそのまま高頻度 rsync する構成は暫定 fallback とする。NFS は、分光計PC側のI/O待ちや障害伝播を避けるため、初期推奨にはしない。

## XFFTS reader boundary

QuicklookProducer はデータを取得しない。データ取得は XFFTS recorder の役割である。Producer は read-only sidecar として complete records を読む。

実装時には以下を必須とする。

- offset / record index cursor を持つ
- file shrink / inode change / rotation を検出する
- incomplete tail を処理しない
- 1 loop あたりの処理上限を持つ
- nice / ionice / CPUQuota で低優先度化する
- sync lag と product warning を分離する
