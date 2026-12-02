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



## v3.12 UI interaction contract

### Product selection と replay pause の正しい関係

v3.12 では、product選択時のpause挙動を以下に固定する。

| 操作 | `pause on product click = ON` | `pause on product click = OFF` | 理由 |
|---|---|---|---|
| Product dropdown変更 | replayを停止 | replayを継続 | product比較時に選択できるようにする |
| Thumbnail click | replayを停止 | replayを継続 | all-product thumbnailsから比較対象を選ぶ操作 |
| Product status row click | replayを停止 | replayを継続 | warn/watch productを確認する操作 |
| Scenario変更 | replayを停止 | replayを停止 | 観測sequence自体が変わるため |
| TP scale変更 | replayを停止 | replayを停止 | 表示計算条件が変わるため |
| TP/RMS range変更 | replayを停止 | replayを停止 | QC計算条件が変わるため |
| Time slider操作 | replayを停止 | replayを停止 | ユーザーが明示的に時刻を指定するため |
| Data source mode変更 | replayを停止 | replayを停止 | available data time の意味が変わるため |

この仕様により、product selection は比較操作として扱い、その他の観測状態・解析条件変更とは分離する。実機Viewerでも同じ考え方が望ましい。product選択はViewer内の焦点変更にすぎず、Producerやrecord処理を止める理由にはならない。

### v3.10 staged updateを採用しない理由

v3.10では selected product を優先し、all-product thumbnails/statusを段階的に更新した。しかし実際には、長時間観測後半で全productが揃うまでが遅く、観測者にとって「いつ全体を信用してよいか」が分かりにくかった。v3.12ではこのUI方針を採用しない。全productの状態は、遅い staged UI ではなく、Producer側の事前計算またはWorker/background cacheにより実用的に揃えるべきである。

### v3.12での検証対象

- Play replayで時刻が実際に進む。
- Pause replayで時刻が止まる。
- 再度Playで再開する。
- product selection checkbox ON/OFFが実際のpause動作に反映される。
- product selection以外のcontrolはreplay中に操作するとpauseする。
- TP monitor と OBSMODE bar の時間軸は同じ余白・同じ時間binを共有する。

<!-- This v3.8 expanded file preserves the full v3.5/v3.3 integrated body and integrates v3.8 changes inline at the top and end. -->

# 02 quicklook ui and data contract ja 20260617 v3 8 expanded integrated



# v3.8 UI / data contract 統合更新

## UIの基本分離

v3.8 では、画面上の情報を以下の3層に分ける。

1. **Uncalibrated / availability layer**
   - All-product TP monitor
   - OBSMODE timeline
   - Raw reference spectra
   - DATA SYNC / source mode / lag

2. **Rough calibrated spectral layer**
   - selected product calibrated spectrum
   - all-product calibrated thumbnails
   - current spectrum
   - all completed average

3. **Operational status layer**
   - Product status
   - Sync status
   - Mode / long-view explanation
   - Repeat / accumulation scope

これらは視覚的にも意味的にも混ぜない。特に sync lag で Product status を warn にしてはならない。

## RadioPointing

RadioPointing は一つの mode 名であっても、Quicklook 上は scan 型と point 型に分ける。

### RadioPointing scan

- OTF と同じ扱い。
- scan integration window ごとに current spectrum を更新する。
- UI の `OTF spectrum sec` と同等の設定を `scan spectrum sec` として使う。
- pointing fit 用には scan coordinate / integrated intensity / peak offset / fit residual を表示する。

### RadioPointing point

- PSW/Grid と同じ扱い。
- completed 30 s ON point ごとに current spectrum を更新する。
- point map 上に integrated intensity と fit result を表示する。

## repeat accumulation

観測指示書で repeat count がある場合、Quicklook は以下の scope を区別する。

- `current_repeat`: 現在の repeat だけで current/all を見る。
- `all_repeats`: すべての repeat を一つの観測として蓄積する。
- `both`: Producer は両方の running mean を保持し、Viewer で切替える。

MVP 推奨は `both` である。operator は、repeat 途中の異常と最終的な全 repeat 平均を区別して見たいためである。

## Skydip

Skydip は通常の `.obs` file-based observation ではない。UI 上も通常の ON average ではなく、airmass 依存を表示する。

- x 軸: airmass = 1 / sin(elevation)
- y 軸: rough Tsky または normalized TP
- HOT before / HOT after を明示
- sky elevation points を表示
- rough tau fit と residual を表示
- fit 点数不足は Product status ではなく Skydip fit status に出す

## Replay responsiveness

Replay 中でも operator は product や表示範囲を選べなければならない。v3.6以降の方針は以下である。

- replay tick では軽量描画のみを行う。
- all-product thumbnails と Product status table は throttle する。
- menu / product select / table row / thumbnail の pointerdown または focus で即 pause する。
- Pause と Play は timer callback を含めて検証する。

## Data source mode

Viewer は observed time ではなく available data time を基準に描画する。Direct local の場合は両者が一致する。rsync mirror の場合は available data time が遅れる。

```text
observed_time_sec >= available_time_sec
sync_lag_sec = observed_time_sec - available_time_sec
```

Quicklook の図は available complete records だけを使う。まだ届いていない未来の record は絶対に読まない。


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

# Quicklook UI / Data Contract v3.2

作成日: 2026-06-16

---

## 0. 結論

Quicklook の data contract は、次を保証するための契約である。

```text
- Product catalog は観測開始時に確定する。
- Quicklook config は record.toml quicklook section から resolved JSON として確定する。
- TP は全 OBSMODE で available complete record ごとに append する。
- Spectra は completed unit ごとに current と running mean を更新する。
- Direct local / rsync mirror に関わらず、viewer は available complete records だけを表示する。
- Source status / Mirror sync status / Product status を分離する。
```

---

## 1. Directory layout 推奨

```text
<quicklook_root>/
  current_session.json
  source_status.json
  sessions/
    <session_id>/
      manifest.json
      product_catalog.json
      quicklook_config_resolved.json
      producer_status.json
      latest/
        tp_latest_summary.json
        product_status.json
        spectra_current_preview.json
        spectra_running_mean_preview.json
      timeseries/
        tp_chunk_000001.npz
        tp_chunk_000002.npz
      spectra/
        spectra_chunk_000001.npz
        spectra_chunk_000002.npz
      flags/
        done.flag
        abort.flag
        error.flag
```

解析PC mirror 側には、rsyncで同期する source tree とは別にローカル状態を持つ。

```text
<mirror_root>/
  mirror_status.json          # 解析PCローカル。rsyncで上書きしない。
  current_session.json        # sourceからrsync
  source_status.json          # sourceからrsync
  sessions/<session_id>/...   # sourceからrsync
```

### mutable / immutable

```text
manifest.json                    immutable after creation
product_catalog.json              immutable after creation
quicklook_config_resolved.json    immutable after creation
producer_status.json              mutable small JSON
source_status.json                mutable small JSON
mirror_status.json                analysis-PC local mutable JSON
latest/*                          mutable small JSON, overwrite-safe
chunks/*.npz                      immutable once closed
flags/*                           created once
```

実装上は chunk を一時名で書いてから atomic rename する。

```text
write:  tp_chunk_000123.npz.tmp
rename: tp_chunk_000123.npz.tmp -> tp_chunk_000123.npz
```

---

## 2. product_catalog.json

必須 field:

```text
product_id
short_label
display_label
family_id
recording_group_id
stream_group_id
stream_id
window_id
line_name
rest_frequency_ghz
frontend
lo_chain_id
beam_id
polarization
board_id
spectrometer_nchan_actual
saved_nchan_actual
velocity_min_kms
velocity_max_kms
velocity_definition
velocity_frame
preview_points
```

Quicklook 用に resolved する field:

```text
tp_channel_ranges
rms_channel_ranges
quicklook_group_id
spectrum_update_mode
otf_spectrum_integration_sec
status_profile_id
```

`tp_channel_ranges` と `rms_channel_ranges` は、record.toml の quicklook velocity range を product ごとの channel range に変換した結果である。

---

## 3. quicklook_config_resolved.json

Viewer は TOML を毎回解釈しない。record resolver が次を出す。

```text
schema_version
source_recording_window_toml
source_lo_profile_toml
resolved_at_unix
products[]:
  product_id
  group_id
  range_basis
  tp_ranges_kms
  tp_channel_ranges
  rms_ranges_kms
  rms_channel_ranges
  spectrum_update_mode
  otf_spectrum_integration_sec
  status_profile
  validation_state: ok | warn | error
  validation_messages[]
```

---

## 4. TP timeseries chunk

推奨は compact binary chunk。JSONL は確認には便利だが、長時間・多 product では主形式にしない。

```text
tp_chunk_000001.npz
  time_unix_start      float64[ntime]
  time_elapsed_sec     float64[ntime]
  obsmode_code         uint8[ntime]
  product_index        int16[nproduct]
  tp_raw               float32[nproduct, ntime]
  finite_fraction      float32[nproduct, ntime]
  record_index         int64[ntime]
```

表示時の adaptive binning は viewer 側で行う。ただし producer が summary cache を出してもよい。

---

## 5. Spectra data

### 5.1 current spectrum preview

```text
spectra_current_preview.json
  product_id
  velocity_axis_preview_kms
  current_spectrum_K_preview
  current_unit_start_unix
  current_unit_stop_unix
  current_unit_kind
  current_rms_K
```

### 5.2 running mean preview

```text
spectra_running_mean_preview.json
  product_id
  velocity_axis_preview_kms
  running_mean_spectrum_K_preview
  n_completed_spectra
  running_mean_rms_K
```

### 5.3 高分解能データ

production 実装では preview の他に saved channel resolution の spectrum を持ってもよい。

```text
spectra_chunk_000123.npz
  product_index
  velocity_axis_saved_kms
  current_spectrum_K_saved
  running_mean_spectrum_K_saved
```

Viewer はまず preview を表示し、必要時だけ高分解能を読む。

---

## 6. Viewer 実装方式

二つの方式を許容する。

```text
A. Lightweight Python service + web UI
   - PythonがNPZを読み、JSON/array endpointを提供する。
   - 長時間・多productでは推奨。

B. Static web UI + latest JSON
   - latest preview JSONだけで表示する。
   - history chunkの直接閲覧は限定的。
```

v2.24 simulator は B に近いが、実機では A の方が安全である。

---

## 7. status

### 7.1 product_status.json

```text
product_id
status: ok | watch | warn | unknown
reason
current_rms_K
running_mean_rms_K
relative_rms_ratio
n_completed_spectra
latest_tp_raw
latest_obsmode
```

status 判定方針:

```text
- current RMS だけで warn にしない。
- family 内 median / MAD などとの相対比較を基本にする。
- 初期蓄積不足は unknown または watch。
- 明示的な欠損・非有限値・product固有の異常は warn。
- sync lag / rsync停止は product warn に混ぜない。
```

### 7.2 source_status.json / producer_status.json

```text
producer_state: running | stopped | error
latest_record_index
latest_record_time_unix
reader_cursor_record
reader_cursor_byte
producer_lag_sec
last_error
```

### 7.3 mirror_status.json

解析PCローカルに保存する。

```text
data_source_mode: direct_local | rsync_mirror
last_sync_start_unix
last_sync_end_unix
last_sync_exit_code
last_sync_elapsed_sec
observed_time_sec
available_time_sec
sync_lag_sec
sync_state: live | delayed | stale | disconnected
```

---

## 8. UI acceptance に関わる data contract 条件

```text
- OBSMODE bar と TP monitor は同じ time bin start/stop と同じ x mapping を使う。
- All-product TP heatmap は product label margin を含むが、time mapping は OBSMODE と共有する。
- spectra thumbnails は全 product を必ず表示する。
- current spectrum と running mean は同じ completed spectrum stream から作る。
- running mean は count + mean で逐次更新する。
- Direct localでもrsyncでも、plot/status/spectra は available_time_sec までだけを使う。
```


---

# Appendix A. legacy quicklook_data_contract_v1 retained

# NECST/XFFTS Quicklook Data Contract v1

作成日: 2026-06-15  
位置づけ: `quicklook_user_output_contract_v1.md` と `quicklook_mvp_scope_v1.md` を実装可能な producer/viewer 間データ契約に落とした文書。  
対象: Offline prototype, Analysis PC viewer, Spectrometer QuicklookProducer, Sync daemon。  

---

## 0. 結論

MVP v1 では、producer と viewer の間で受け渡す quicklook data を、以下の 5 種類に固定する。

```text
1. current_session.json
   現在どの session を見ればよいかを示す mutable pointer。

2. manifest.json
   session 全体の静的情報。

3. product_catalog.json
   product / family / channel window の定義。

4. latest/*.npz, latest/*.json
   観測中 viewer が上書き同期して読む最新状態。
   latest spectrum, cumulative spectrum, product status を含む。

5. timeseries/*.jsonl
   TP monitor 用の append-only chunk。
   HOT/OFF/ON/SKY/OTHER を含む全 OBSMODE の Total Power を保存する。
```

MVP v1 では、RMS は data contract 上の予約項目として扱う。ON RMS 本体は v1.5 で実装してよい。したがって v1 の必須契約は次に限定する。

```text
必須:
  - product catalog
  - latest product spectrum
  - cumulative product spectrum
  - product status
  - TP timeseries
  - OBSMODE label
  - latest age / n_dump / finite_fraction / zero_fraction

予約・任意:
  - ON RMS
  - rough calibrated spectrum
  - family coadd spectrum
  - item-integrated spectrum
  - SDFITS report link
```

この data contract は、**offline prototype でも live producer でも同じ形式を使う**。最初は offline prototype がこの形式を生成し、viewer が読めることを確認する。その後、分光計 PC 側の QuicklookProducer が同じ形式を出す。

---

## 1. 用語・単位・正方向・規約

### 1.1 product

Quicklook の最小表示・統計単位。

```text
product = 1本の時系列スペクトル系列
```

例:

```text
1LU_SPW0
2RU_SPW0
IF03_SPW1
```

1 IF が複数 spectral window に分割される場合、それぞれを別 product とする。

### 1.2 family

同じ周波数設定・同じ線・同じ channel/velocity 解釈を持つ product の集合。

```text
family_id = 12CO
family_id = 13CO
family_id = C18O
```

ただし、MVP v1 では family は **分類・表示の補助情報**である。family coadd は必須実装に含めない。

### 1.3 channel

XFFTS native channel。0 始まり。

channel window は Python slice と同じく、右端を含まない。

```text
[c_start, c_stop)
```

例:

```text
[1000, 1200) は channel 1000 から 1199 までを含む。
```

### 1.4 time

時刻は UNIX 秒を基本とする。

```text
time_unix: float64, UTC based POSIX seconds
```

表示用に ISO 文字列を併記してもよいが、機械可読な主時刻は UNIX 秒とする。

### 1.5 OBSMODE

以下を標準 label とする。

```text
ON
OFF
HOT
SKY
OTHER
UNKNOWN
NO_OBSMODE
```

正規化規則:

```text
空文字 / None / NaN / 欠損:
  NO_OBSMODE

既知 label 以外:
  UNKNOWN または元 label を raw_obsmode に保持し obsmode=UNKNOWN
```

重要: `UNKNOWN` と `NO_OBSMODE` は捨ててはいけない。

### 1.6 Total Power

Total Power は指定 channel range における raw spectrum の平均である。

```text
TP_p(t) = mean_{c in W_TP} S_p(t, c)
```

- 全 OBSMODE で定義する。
- HOT/OFF/ON/SKY/OTHER すべてで出す。
- 単位は MVP v1 では raw count / arbitrary unit とする。

### 1.7 RMS

RMS は ON 点に対する rough chopper-wheel 指標である。

- MVP v1 では必須ではない。
- v1.5 で `rms_latest_on`, `rms_cumulative_on`, `n_on_valid` を追加する。
- HOT/OFF/SKY/OTHER 中は RMS を未定義として扱う。

---

## 2. Directory layout

### 2.1 分光計 PC 側 root

```text
/data/xffts_quicklook/
```

### 2.2 解析 PC 側 mirror

```text
/data/xffts_quicklook_mirror/
```

### 2.3 Session layout

MVP v1 の標準 layout は以下とする。

```text
/data/xffts_quicklook/
  current_session.json
  status.json
  sessions/
    <session_id>/
      manifest.json
      product_catalog.json
      latest/
        product_latest.npz
        product_cumulative.npz
        product_status.json
      timeseries/
        tp_000001.jsonl
        tp_000002.jsonl
      flags/
        done.flag
        abort.flag
        error.flag
```

MVP v1 では以下は作ってもよいが必須ではない。

```text
      figures/
      reports/
      items/
      spectra/
```

### 2.4 Mutable / immutable の区別

| Path | 種類 | 更新方法 | 同期方針 |
|---|---|---|---|
| `current_session.json` | mutable | 上書き | 通常 rsync |
| `status.json` | mutable | 上書き | 通常 rsync |
| `manifest.json` | immutable after creation | 原則変更しない | `--ignore-existing` 可 |
| `product_catalog.json` | immutable after creation | 原則変更しない | `--ignore-existing` 可 |
| `latest/*.npz` | mutable | 上書き | 通常 rsync |
| `latest/*.json` | mutable | 上書き | 通常 rsync |
| `timeseries/*.jsonl` | immutable chunk | 完成後変更しない | `--ignore-existing` 可 |
| `flags/*.flag` | immutable marker | 作成後変更しない | `--ignore-existing` 可 |

---

## 3. Atomic write rule

すべての writer は、書き込み中ファイルを viewer/sync が読まないように、`.tmp` に書いてから同一 filesystem 内で rename する。

```text
product_latest.npz.tmp
  -> product_latest.npz

tp_000123.jsonl.tmp
  -> tp_000123.jsonl
```

実装では Python の `os.replace(tmp, final)` を使う。

Viewer と sync は以下を無視する。

```text
*.tmp
*.part
```

MVP v1 では quicklook は正式データではないため、毎 chunk の過剰な `fsync` は必須にしない。raw 記録への I/O latency 影響を避ける方を優先する。

---

## 4. Schema versioning

全 JSON / NPZ には schema version を入れる。

```text
schema_version = "necst_xffts_quicklook_v1"
```

細分類が必要な場合は以下を使う。

```text
necst_xffts_quicklook_current_session_v1
necst_xffts_quicklook_manifest_v1
necst_xffts_quicklook_product_catalog_v1
necst_xffts_quicklook_product_latest_v1
necst_xffts_quicklook_product_cumulative_v1
necst_xffts_quicklook_product_status_v1
necst_xffts_quicklook_tp_timeseries_v1
```

Viewer は未知 schema version に対して明示的に error を出す。黙って解釈してはいけない。

---

## 5. `current_session.json`

### 5.1 目的

解析 PC 側が「今どの session を見るべきか」を知るための pointer。

### 5.2 Path

```text
/data/xffts_quicklook/current_session.json
```

### 5.3 Schema

```json
{
  "schema_version": "necst_xffts_quicklook_current_session_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "session_dir": "sessions/necst_otf_20260321_201209_orion-kl",
  "record_name": "necst_otf_20260321_201209_orion-kl",
  "observation_type": "OTF",
  "state": "running",
  "updated_unix": 1774104731.5,
  "updated_iso": "2026-03-21T20:12:11.500Z"
}
```

### 5.4 Required fields

```text
schema_version
session_id
session_dir
record_name
state
updated_unix
```

### 5.5 state values

```text
idle
starting
running
completed
aborted
error
unknown
```

---

## 6. `manifest.json`

### 6.1 目的

session 全体の静的情報を保持する。

### 6.2 Path

```text
sessions/<session_id>/manifest.json
```

### 6.3 Schema

```json
{
  "schema_version": "necst_xffts_quicklook_manifest_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "record_name": "necst_otf_20260321_201209_orion-kl",
  "observation_type": "OTF",
  "created_unix": 1774104729.0,
  "created_iso": "2026-03-21T20:12:09.000Z",
  "quicklook_root": "/data/xffts_quicklook",
  "channel_axis": "native_xffts_channel",
  "channel_origin": 0,
  "channel_stop_exclusive": true,
  "save_channel_binned_spectrum": false,
  "latest_update_sec": 2.0,
  "tp_chunk_sec": 2.0,
  "producer": "offline_prototype",
  "producer_version": "0.1.0"
}
```

### 6.4 Required fields

```text
schema_version
session_id
record_name
observation_type
created_unix
channel_axis
channel_origin
channel_stop_exclusive
save_channel_binned_spectrum
```

### 6.5 observation_type values

```text
PSW
GRID
OTF
RSKY
SKYDIP
RADIO_POINTING
UNKNOWN
```

---

## 7. `product_catalog.json`

### 7.1 目的

Product の定義、family の定義、channel window の定義を保持する。

MVP v1 で最重要のファイルである。

### 7.2 Path

```text
sessions/<session_id>/product_catalog.json
```

### 7.3 Schema

```json
{
  "schema_version": "necst_xffts_quicklook_product_catalog_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "products": [
    {
      "product_id": "1LU_SPW0",
      "display_name": "1LU SPW0",
      "stream": "1LU",
      "if_id": "1LU",
      "spw_id": "SPW0",
      "family_id": "12CO",
      "coadd_group_id": "12CO_main",
      "coadd_allowed": true,
      "nchan": 32768,
      "channel_axis_id": "native_32768_2500MHz",
      "enabled": true
    }
  ],
  "families": [
    {
      "family_id": "12CO",
      "display_name": "12CO",
      "coadd_group_id": "12CO_main",
      "coadd_allowed": true,
      "default_display": true
    }
  ],
  "windows": {
    "total_power": [0, 32768],
    "line": null,
    "rms": null
  }
}
```

### 7.4 Product required fields

```text
product_id
stream
if_id
spw_id
family_id
coadd_group_id
coadd_allowed
nchan
enabled
```

### 7.5 Product optional fields

```text
display_name
board_id
pol_id
beam_id
rest_frequency_Hz
sideband
bandwidth_Hz
channel_spacing_Hz
channel_axis_id
velocity_axis_available
```

### 7.6 Windows

`windows.total_power` は MVP v1 で必須。

```json
"windows": {
  "total_power": [0, 32768],
  "line": [1800, 2200],
  "rms": [[200, 800], [3200, 3800]]
}
```

規約:

```text
- channel range は [start, stop)
- stop は含まない
- null は未設定を意味する
- rms は複数 range を許す
```

MVP v1 では `line` と `rms` は null でもよい。

### 7.7 Coadd rule

MVP v1 では、family coadd を自動生成しなくてよい。ただし将来に備えて以下を記録する。

```text
family_id
coadd_group_id
coadd_allowed
```

重要: `coadd_allowed=true` であっても、MVP v1 viewer は product 単位表示を主とする。family 表示は optional。

---

## 8. `latest/product_latest.npz`

### 8.1 目的

各 product の直近 chunk / integration の平均 spectrum を格納する。

Viewer の main spectrum の左側に対応する。

### 8.2 Path

```text
sessions/<session_id>/latest/product_latest.npz
```

### 8.3 NPZ arrays

必須 arrays:

```text
schema_version        0-d str or bytes
session_id            0-d str or bytes
product_id            shape=(n_product,), str
obsmode               shape=(n_product,), str
time_start_unix       shape=(n_product,), float64
time_stop_unix        shape=(n_product,), float64
n_dump                shape=(n_product,), int32
spectrum_mean         shape=(n_product, nchan_max), float32
valid_channel_count   shape=(n_product,), int32
tp                    shape=(n_product,), float32
finite_fraction       shape=(n_product,), float32
zero_fraction         shape=(n_product,), float32
```

任意 arrays:

```text
raw_obsmode           shape=(n_product,), str
metadata_id           shape=(n_product,), str
line_index            shape=(n_product,), int32
status_code           shape=(n_product,), int16
```

### 8.4 `spectrum_mean` と product ごとの nchan

MVP v1 では、すべての product が同じ nchan である場合を主対象とする。

将来 product ごとに nchan が異なる場合に備えて、`valid_channel_count` を必須にする。

```text
spectrum_mean[i, :valid_channel_count[i]] が有効。
spectrum_mean[i, valid_channel_count[i]:] は NaN で埋める。
```

### 8.5 未取得 product

未取得 product は以下で表す。

```text
n_dump = 0
obsmode = "NO_OBSMODE"
time_start_unix = NaN
time_stop_unix = NaN
tp = NaN
finite_fraction = NaN
zero_fraction = NaN
spectrum_mean = NaN
```

---

## 9. `latest/product_cumulative.npz`

### 9.1 目的

各 product について、観測開始から現在までの累積平均 spectrum を格納する。

Viewer の main spectrum の右側に対応する。

### 9.2 Path

```text
sessions/<session_id>/latest/product_cumulative.npz
```

### 9.3 NPZ arrays

必須 arrays:

```text
schema_version             0-d str or bytes
session_id                 0-d str or bytes
product_id                 shape=(n_product,), str
time_start_unix            shape=(n_product,), float64
time_stop_unix             shape=(n_product,), float64
n_dump_total               shape=(n_product,), int64
spectrum_mean              shape=(n_product, nchan_max), float32
valid_channel_count        shape=(n_product,), int32
tp_cumulative              shape=(n_product,), float32
finite_fraction_cumulative shape=(n_product,), float32
zero_fraction_cumulative   shape=(n_product,), float32
```

任意 arrays:

```text
n_on_dump_total            shape=(n_product,), int64
n_off_dump_total           shape=(n_product,), int64
n_hot_dump_total           shape=(n_product,), int64
n_sky_dump_total           shape=(n_product,), int64
```

### 9.4 累積対象

MVP v1 の cumulative spectrum は、**全 OBSMODE を含む累積ではなく、デフォルトでは全 valid dump の raw cumulative** とする。

ただし、viewer は OBMSODE が混在していることを表示する。

将来、以下を追加してよい。

```text
cumulative_on.npz
cumulative_off.npz
cumulative_hot.npz
family_cumulative.npz
```

MVP v1 でこれらを必須にしない理由は、複雑化を避けるためである。

---

## 10. `latest/product_status.json`

### 10.1 目的

Product status table 用の情報を格納する。

### 10.2 Path

```text
sessions/<session_id>/latest/product_status.json
```

### 10.3 Schema

```json
{
  "schema_version": "necst_xffts_quicklook_product_status_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "updated_unix": 1774104731.5,
  "products": [
    {
      "product_id": "1LU_SPW0",
      "family_id": "12CO",
      "latest_age_sec": 1.2,
      "current_obsmode": "ON",
      "tp_latest": 12345.6,
      "tp_ratio": 1.02,
      "n_dump_latest": 5,
      "n_dump_total": 342,
      "finite_fraction": 1.0,
      "zero_fraction": 0.0,
      "status": "OK",
      "reason": ""
    }
  ],
  "producer_status": {
    "quicklook_drop_count": 0,
    "last_write_unix": 1774104731.5,
    "producer_level": 1
  }
}
```

### 10.4 status values

```text
OK
WARN
ALERT
NO_DATA
DISABLED
UNKNOWN
```

### 10.5 MVP v1 status 判定の最小規則

MVP v1 では以下だけでよい。

```text
NO_DATA:
  n_dump_total == 0

ALERT:
  latest_age_sec > threshold_alert
  または finite_fraction < threshold_finite_alert

WARN:
  latest_age_sec > threshold_warn
  または finite_fraction < threshold_finite_warn
  または zero_fraction > threshold_zero_warn

OK:
  上記以外
```

`tp_ratio` は表示用であり、MVP v1 で自動判定に使わなくてもよい。

---

## 11. `timeseries/tp_*.jsonl`

### 11.1 目的

TP monitor 用の時系列 chunk。

TP は全 OBSMODE で必要なので、HOT/OFF/ON/SKY/OTHER/UNKNOWN/NO_OBSMODE をすべて記録する。

### 11.2 Path

```text
sessions/<session_id>/timeseries/tp_000001.jsonl
sessions/<session_id>/timeseries/tp_000002.jsonl
```

### 11.3 1 line schema

```json
{
  "schema_version": "necst_xffts_quicklook_tp_timeseries_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "chunk_id": 1,
  "time_start_unix": 1774104729.0,
  "time_stop_unix": 1774104731.0,
  "time_mid_unix": 1774104730.0,
  "product_id": "1LU_SPW0",
  "obsmode": "ON",
  "raw_obsmode": "ON",
  "metadata_id": "ON003",
  "line_index": 2,
  "n_dump": 5,
  "tp": 12345.6,
  "finite_fraction": 1.0,
  "zero_fraction": 0.0
}
```

### 11.4 Required fields

```text
schema_version
session_id
chunk_id
time_start_unix
time_stop_unix
time_mid_unix
product_id
obsmode
n_dump
tp
finite_fraction
zero_fraction
```

### 11.5 Optional fields

```text
raw_obsmode
metadata_id
line_index
line_label
section_kind
section_label
current_grid_index
current_offset_arcsec
```

Mode-specific context はあれば入れてよい。ただし MVP v1 viewer はなくても動くこと。

---

## 12. `status.json`

### 12.1 目的

Root level の producer / session 状態。

### 12.2 Path

```text
/data/xffts_quicklook/status.json
```

### 12.3 Schema

```json
{
  "schema_version": "necst_xffts_quicklook_root_status_v1",
  "updated_unix": 1774104731.5,
  "state": "running",
  "current_session_id": "necst_otf_20260321_201209_orion-kl",
  "quicklook_enabled": true,
  "quicklook_drop_count_total": 0,
  "last_error": null,
  "disk_free_bytes": 123456789000
}
```

### 12.4 Required fields

```text
schema_version
updated_unix
state
quicklook_enabled
```

---

## 13. Flags

### 13.1 Directory

```text
sessions/<session_id>/flags/
```

### 13.2 Files

```text
done.flag
abort.flag
error.flag
```

### 13.3 Contents

Flag file は空でもよいが、JSON を入れることを推奨する。

```json
{
  "schema_version": "necst_xffts_quicklook_flag_v1",
  "session_id": "necst_otf_20260321_201209_orion-kl",
  "state": "completed",
  "created_unix": 1774109999.0,
  "message": "observation completed"
}
```

### 13.4 Rule

```text
- done.flag, abort.flag, error.flag は互いに排他的であることが望ましい。
- error.flag が存在する場合、viewer は明示的に ERROR 表示する。
- abort.flag が存在する場合、観測は未完了として扱う。
```

---

## 14. RMS v1.5 extension reservation

MVP v1 では RMS を必須にしない。ただし v1.5 のため、以下の field 名を予約する。

### 14.1 `product_status.json` reserved fields

```text
rms_latest_on
rms_cumulative_on
rms_ratio
n_on_valid
rms_status
rms_reason
```

未実装の場合は省略する。`null` を入れてもよい。

### 14.2 ON RMS timeseries

v1.5 で以下を追加してよい。

```text
sessions/<session_id>/timeseries/rms_on_000001.jsonl
```

1 line:

```json
{
  "schema_version": "necst_xffts_quicklook_rms_on_timeseries_v1",
  "session_id": "necst_psw_...",
  "time_mid_unix": 1774104730.0,
  "product_id": "1LU_SPW0",
  "on_id": "ON003",
  "calibration_group_id": "CAL001",
  "rms": 0.123,
  "n_dump_on": 5,
  "rms_window": [[200, 800], [3200, 3800]],
  "status": "OK"
}
```

RMS は ON 点のみ有効である。HOT/OFF/SKY の RMS を作らない。

---

## 15. Family coadd extension reservation

MVP v1 では family coadd は必須ではない。将来以下を追加してよい。

```text
latest/family_latest.npz
latest/family_cumulative.npz
latest/family_status.json
```

ただし coadd は `product_catalog.json` の以下に従う。

```text
family_id
coadd_group_id
coadd_allowed
```

周波数設定が異なる product を自動推測で coadd してはいけない。

---

## 16. Offline prototype requirements

Offline prototype は、この data contract と同じ出力を作る。

### 16.1 入力

MVP prototype の入力はどちらでもよい。

```text
- 既存 SDFITS
- 擬似 spectrum generator
- 将来: raw NECSTDB
```

### 16.2 出力

必ず以下を出す。

```text
current_session.json
status.json
sessions/<session_id>/manifest.json
sessions/<session_id>/product_catalog.json
sessions/<session_id>/latest/product_latest.npz
sessions/<session_id>/latest/product_cumulative.npz
sessions/<session_id>/latest/product_status.json
sessions/<session_id>/timeseries/tp_000001.jsonl
```

### 16.3 検証

Prototype reader は以下を検証する。

```text
- 必須 file が存在する
- schema_version が一致する
- product_id が catalog と latest/status/timeseries で一致する
- spectrum_mean の shape が valid_channel_count と矛盾しない
- TP window が channel 範囲内にある
- OBSMODE が標準 label に正規化されている
```

---

## 17. Viewer requirements

Viewer は data contract v1 に対して以下を行う。

```text
1. current_session.json から session_dir を読む。
2. manifest.json と product_catalog.json を読む。
3. latest/product_latest.npz を読む。
4. latest/product_cumulative.npz を読む。
5. latest/product_status.json を読む。
6. timeseries/tp_*.jsonl を読む。
7. selected product latest spectrum を描く。
8. selected product cumulative spectrum を描く。
9. TP monitor を product × time heatmap または product 別 line として描く。
10. OBSMODE bar を描く。
11. Product status table を出す。
```

Viewer は `*.tmp` を読まない。

Viewer は一部 file が欠けている場合、完全停止ではなく、欠けた panel を `NO DATA` と表示する。

---

## 18. Sync requirements

### 18.1 latest sync

`latest/` は mutable なので、上書き同期する。

```bash
rsync -a --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/sessions/<session_id>/latest/ \
  /data/xffts_quicklook_mirror/sessions/<session_id>/latest/
```

### 18.2 timeseries sync

`timeseries/` は immutable chunk なので、`--ignore-existing` を使える。

```bash
rsync -a --ignore-existing --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/sessions/<session_id>/timeseries/ \
  /data/xffts_quicklook_mirror/sessions/<session_id>/timeseries/
```

### 18.3 root status sync

```bash
rsync -a --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/current_session.json \
  xffts:/data/xffts_quicklook/status.json \
  /data/xffts_quicklook_mirror/
```

### 18.4 注意

`--delete` は MVP v1 では原則使わない。使う場合は `latest/` の mirror に限定し、sessions 全体には使わない。

---

## 19. Error handling

### 19.1 Producer side

Producer は quicklook failure で raw 記録を止めない。

```text
- queue full: drop quicklook packet and increment drop count
- write error: update status.json last_error and continue raw
- disk full: disable quicklook producer, continue raw
- schema write error: log warning, continue raw
```

### 19.2 Viewer side

Viewer は欠損・不完全 quicklook に対して落ちない。

```text
- missing latest: NO DATA
- missing status: UNKNOWN
- corrupt JSONL line: skip line and count warning
- unreadable NPZ: panel ERROR, continue other panels
```

### 19.3 Sync side

Sync failure は解析 PC 側の error とする。分光計 PC 側には影響させない。

---

## 20. Acceptance criteria for data contract v1

Data contract v1 は以下を満たす必要がある。

```text
1. Offline prototype がこの layout を生成できる。
2. Viewer がこの layout だけで dashboard を描ける。
3. product_id が全 file で一貫している。
4. TP monitor に HOT/OFF/ON/SKY/OTHER/UNKNOWN/NO_OBSMODE が出せる。
5. 1 IF 複数 SPW を product として表現できる。
6. family/coadd 情報を記録できるが、coadd は必須ではない。
7. RMS を v1.5 で追加できる予約 field がある。
8. latest は上書き同期できる。
9. timeseries は immutable chunk として追加同期できる。
10. `.tmp` を読まない設計になっている。
```

---

## 21. MVP v1 で意図的に未解決にすること

以下は data contract に拡張余地を残すが、MVP v1 の必須仕様にはしない。

```text
- formal calibrated spectrum
- ON RMS の正式実装
- rough chopper-wheel の詳細 schema
- family coadd NPZ
- item-integrated spectrum
- Grid map
- OTF map
- Skydip tau
- Radio pointing fit
- raw sync status
- SDFITS report linkage
```

これらは Step 4 以降、または v1.5 / v2 の仕様で扱う。

---

## 22. 次に作るべきもの

この data contract に従い、次に作るべきものは以下である。

```text
1. quicklook_test_acceptance_plan_v1.md
2. offline prototype CLI design
3. sample sidecar generator
4. sidecar validator
5. dashboard renderer prototype
```

実装着手順は以下とする。

```text
1. 擬似 data で product_catalog.json を作る。
2. 擬似 spectrum で product_latest.npz / product_cumulative.npz を作る。
3. TP jsonl を作る。
4. validator で schema を確認する。
5. viewer で 1 枚の dashboard を描く。
6. その後に SDFITS / raw 由来の offline builder に接続する。
```


# v3.3追加: v2.24 UIとの厳密対応

## A. Panel配置

- 左: All-product TP monitor / OBSMODE timeline / selected TP / Raw reference spectra。
- 右: Rough calibrated spectra / All-product calibrated spectra thumbnails。
- 下: Product status / Mode explanation。
- 上: Data sync status を summary に含める。

## B. 再発禁止UI不具合

1. TP heatmap と OBSMODE bar のplot areaがずれる。
2. thumbnailの黄色枠がstatusと無関係に出る。
3. pause replayでtimerが止まらない。
4. all product spectraがselected productだけになる。
5. Product statusが全warnになる。
6. OTF spectrum integration selectorが消える。
7. spectrum横軸・温度軸・0K baselineがない。

## C. Data contractへの反映

- plot時刻は `available_time_sec`。
- `observed_time_sec` は上部summaryとsync statusにのみ使う。
- `current_spectrum` は completed unit。
- `average_spectrum` は completed units の running mean。
- `preview_points` は表示用であり、`saved_nchan_actual` と別。


## v3.3 explicit plot margin rule

`TP_TIME_MARGIN` は TP heatmap, OBSMODE timeline, selected TP が共有する plot-area margin である。product label 用の左余白と右paddingを全canvasで一致させ、HOT/OFF/ONの時刻位置ずれを禁止する。


## v3.4 DataContract追加: mode subtype, repeat, skydip

### mode subtype

`obs_mode` だけでは radio pointing の scan/point を区別できないため、DataContractに `mode_subtype` を追加する。

```json
{
  "obs_mode": "radiopointing",
  "mode_subtype": "scan",
  "spectrum_update_unit": "integration_window"
}
```

許可値:

- `obs_mode = "radiopointing"`, `mode_subtype = "scan" | "point"`
- `obs_mode = "skydip"`, `mode_subtype = "elevation_point"`
- 既存PSW/Grid/OTFは必要に応じて `point` / `scan` を付けてもよい。

### repeat metadata

```json
{
  "repeat_index": 2,
  "repeat_count": 5,
  "repeat_scope": "current_repeat",
  "repeat_boundary": true
}
```

Viewerは `current_repeat` と `all_repeats` のaccumulationを切替可能にする。Producerは `both` 設定時にscope別のrunning meanを保持する。

### skydip metadata

```json
{
  "obs_mode": "skydip",
  "elevation_deg": 45.0,
  "airmass": 1.414,
  "skydip_point_index": 4,
  "fit_status": "waiting|ok|watch|warn",
  "tau_rough": 0.18,
  "fit_residual_k": 6.2
}
```

Skydip main panelはairmassをx軸にし、y軸単位を必ず明示する。


---

# v3.8 implementation notes appended for traceability



# v3.8 UI / data contract 統合更新

## UIの基本分離

v3.8 では、画面上の情報を以下の3層に分ける。

1. **Uncalibrated / availability layer**
   - All-product TP monitor
   - OBSMODE timeline
   - Raw reference spectra
   - DATA SYNC / source mode / lag

2. **Rough calibrated spectral layer**
   - selected product calibrated spectrum
   - all-product calibrated thumbnails
   - current spectrum
   - all completed average

3. **Operational status layer**
   - Product status
   - Sync status
   - Mode / long-view explanation
   - Repeat / accumulation scope

これらは視覚的にも意味的にも混ぜない。特に sync lag で Product status を warn にしてはならない。

## RadioPointing

RadioPointing は一つの mode 名であっても、Quicklook 上は scan 型と point 型に分ける。

### RadioPointing scan

- OTF と同じ扱い。
- scan integration window ごとに current spectrum を更新する。
- UI の `OTF spectrum sec` と同等の設定を `scan spectrum sec` として使う。
- pointing fit 用には scan coordinate / integrated intensity / peak offset / fit residual を表示する。

### RadioPointing point

- PSW/Grid と同じ扱い。
- completed 30 s ON point ごとに current spectrum を更新する。
- point map 上に integrated intensity と fit result を表示する。

## repeat accumulation

観測指示書で repeat count がある場合、Quicklook は以下の scope を区別する。

- `current_repeat`: 現在の repeat だけで current/all を見る。
- `all_repeats`: すべての repeat を一つの観測として蓄積する。
- `both`: Producer は両方の running mean を保持し、Viewer で切替える。

MVP 推奨は `both` である。operator は、repeat 途中の異常と最終的な全 repeat 平均を区別して見たいためである。

## Skydip

Skydip は通常の `.obs` file-based observation ではない。UI 上も通常の ON average ではなく、airmass 依存を表示する。

- x 軸: airmass = 1 / sin(elevation)
- y 軸: rough Tsky または normalized TP
- HOT before / HOT after を明示
- sky elevation points を表示
- rough tau fit と residual を表示
- fit 点数不足は Product status ではなく Skydip fit status に出す

## Replay responsiveness

Replay 中でも operator は product や表示範囲を選べなければならない。v3.6以降の方針は以下である。

- replay tick では軽量描画のみを行う。
- all-product thumbnails と Product status table は throttle する。
- menu / product select / table row / thumbnail の pointerdown または focus で即 pause する。
- Pause と Play は timer callback を含めて検証する。

## Data source mode

Viewer は observed time ではなく available data time を基準に描画する。Direct local の場合は両者が一致する。rsync mirror の場合は available data time が遅れる。

```text
observed_time_sec >= available_time_sec
sync_lag_sec = observed_time_sec - available_time_sec
```

Quicklook の図は available complete records だけを使う。まだ届いていない未来の record は絶対に読まない。
