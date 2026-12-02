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



## v3.12時点でrecord TOMLへ入れないもの

`pause on product click` はViewerの操作性に関する設定であり、recording window や観測天体、line、速度範囲、TP/RMS範囲とは独立である。そのため、record TOMLの `[quicklook]` section には入れない。record TOML に入れるべきなのは、観測・line・productに依存するQuicklook解析条件である。

record TOML に入れる候補:

- product / recording group / window に対応する `tp_ranges_kms`
- `rms_ranges_kms`
- OTF / radio pointing scan の spectrum integration 秒数の既定値
- repeat accumulation の既定方針
- status profile の科学的・観測モード依存設定

record TOML に入れないもの:

- replay speed
- pause on product click
- thumbnail更新頻度
- browser表示上のpanel開閉状態
- userごとのUI preference

この分離は、Quicklookの再現性と運用性のために重要である。record TOMLは観測データと解析条件を説明するものであり、Viewerの操作好みを混ぜない。

<!-- This v3.8 expanded file preserves the full v3.5/v3.3 integrated body and integrates v3.8 changes inline at the top and end. -->

# 03 quicklook record toml extension proposal ja 20260617 v3 8 expanded integrated



# v3.8 record.toml / runtime defaults 統合更新

## 原則

`recording_window.toml` に入れる Quicklook 設定は、recording group / window / line / product family に依存する設定に限定する。観測指示書を使わない runtime command である Skydip はここに入れない。

## file-based 観測用の Quicklook 設定

対象は OTF, PSW, Grid, RadioPointing である。設定は defaults と groups に分ける。

```toml
[quicklook.defaults]
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
psw_grid_spectrum_update = "completed_on"
repeat_accumulation_scope = "both"

[quicklook.modes.radiopointing]
scan_update = "integration_window"
point_update = "completed_on"
scan_integration_sec = 5.0
fit_product_scope = "sum_by_family"

[[quicklook.groups]]
recording_group = "co115_12CO_J1_0"
windows = ["12CO_J1_0"]
tp_ranges_kms = [[-40.0, 40.0]]
rms_ranges_kms = [[-150.0, -100.0], [100.0, 150.0]]
```

## Skydip runtime defaults

Skydip は observatory/runtime defaults として別ファイルに分離する。

```toml
[skydip_quicklook]
x_axis = "airmass"
y_axis = "ta_sky_rough"
fit_enabled = true
fit_model = "single_slab_rough"
min_points_for_fit = 4
tau_warn_range = [0.0, 1.5]
residual_watch_k = 15.0
```

この分離により、recording window 設定を line/product 用に保ち、Skydip の runtime 性を壊さない。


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

# record.toml Quicklook section 提案 v3.2

作成日: 2026-06-16  
目的: 観測天体・Line に依存する TP/RMS/Quicklook 表示設定を、recording window 設定と同じ文脈で簡潔に持たせる。

---

## 0. 結論

Quicklook 用設定は、データ出力仕様そのものを変えない補助設定として `record.toml` または `recording_window_*.toml` に追加する。

```text
[quicklook]
[quicklook.defaults]
[[quicklook.groups]]
```

の 3 階層に限定する。

```text
1. [quicklook]
   Quicklook section 全体の有効/無効と schema version。

2. [quicklook.defaults]
   全 product に共通の既定値。

3. [[quicklook.groups]]
   recording_group / window / stream に対する上書き。
```

product ごとの細かい override は原則使わない。必要な場合だけ `streams = [...]` で group を分ける。

---

## 1. 設計方針

### 1.1 record.toml に置く理由

TP/RMS の速度範囲は次に強く依存する。

```text
- 観測する line
- 天体の速度範囲
- 期待される line width
- baseline に使える速度範囲
- recording window の保存範囲
```

したがって、viewer の手入力だけに置くと再現性が落ちる。recording window と同じファイルに Quicklook 用 velocity range を置くと、product catalog 生成時に自然に解決できる。

### 1.2 Quicklook設定に持たせるもの

```text
- TP monitor に使う速度範囲
- RMS baseline に使う速度範囲
- OTF spectrum integration 秒数
- PSW/Grid spectrum 更新単位
- status 判定 profile
- UI group label
```

持たせないもの:

```text
- 本解析 pipeline の詳細 parameter
- gridding parameter
- SDFITS 出力制御
- science calibration の最終 parameter
```

---

## 2. 最小 schema 案

```toml
[quicklook]
schema_version = "quicklook_setup_v1"
enabled = true
strict_validation = false

[quicklook.defaults]
range_basis = "velocity"
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
psw_grid_spectrum_update = "completed_on"
status_profile = "family_relative_rms_v1"
show_raw_references = true
show_mode_normalized_tp = true
invalid_range_policy = "warn_and_disable_metric"

[[quicklook.groups]]
group_id = "ql_co115_12co_j1_0"
recording_groups = ["co115_12CO_J1_0"]
windows = ["12CO_J1_0"]
label = "115 GHz 12CO J=1-0"
tp_ranges_kms = [[-50.0, 80.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
```

---

## 3. Field 定義

```text
range_basis:
  "velocity" を基本とする。channel指定は詳細運用向け。

tp_ranges_kms:
  TP monitor / selected TP に使う速度範囲。
  line band を使うか line-free band を使うかは観測目的で決める。

rms_ranges_kms:
  calibrated spectra の RMS を測る baseline 速度範囲。
  原則として expected line range と重ならない。

otf_spectrum_integration_sec:
  OTF current spectrum を更新する completed integration window 秒数。

psw_grid_spectrum_update:
  "completed_on" を基本とする。
  PSW/Gridでは途中ONではなくON完了後に spectrum/current/all を更新する。

status_profile:
  Product status 判定の profile 名。

invalid_range_policy:
  "warn_and_disable_metric" を基本にする。
  保存window外のrangeを黙ってclipしない。
```

---

## 4. group matching

各 product に対して、次で group を解決する。

```text
product.recording_group_id ∈ quicklook.groups.recording_groups
かつ
product.window_id ∈ quicklook.groups.windows
かつ
streams が指定されていれば product.stream_id ∈ streams
```

複数 group に match したら、暗黙の優先順位で解決しない。

```text
0 match: defaults を使う。
1 match: その group を使う。
2+ match: validation error。
```

---

## 5. velocity → channel 変換

`tp_ranges_kms` と `rms_ranges_kms` は、product catalog 生成時に product ごとの velocity axis を使って channel range に変換する。

```text
quicklook_config_resolved.json:
  product_id
  group_id
  tp_ranges_kms
  tp_channel_ranges
  rms_ranges_kms
  rms_channel_ranges
```

変換時の規則:

```text
- saved window の velocity_min_kms / velocity_max_kms を使う。
- axis direction は product metadata に従う。
- 保存範囲外なら validation warning/error にする。
- 黙ってclipしない。
```

---

## 6. 互換性

`[quicklook]` section がなければ、Quicklook は観測所 defaults を使う。

```text
[quicklook] absent:
  warning ではなく info として扱う。
  Quicklook は動くが、UI に "using default quicklook ranges" を表示する。
```

これは、過去の record.toml を壊さないためである。

---

## 7. validation 項目

観測開始前に次を検査する。

```text
- group_id が重複していない。
- group matching が 2+ にならない。
- recording_group/window/stream が実在する。
- velocity range が保存 window 範囲内にある。
- RMS range が expected line range と完全に重なっていない。
- OTF spectrum integration sec が正。
- status_profile が既知。
```

`strict_validation = false` では、Quicklook設定の問題は観測停止ではなく Quicklook degraded/watch として扱う。`strict_validation = true` では preflight error にできる。

---

## 8. NANTEN2 12CO multi setup 例

添付の recording window では、以下のように group/window 単位で簡潔に書ける。

```text
co230_12CO_J2_1 / 12CO_J2_1
co115_12CO_J1_0 / 12CO_J1_0
co110_13CO_C18O_multi_window / 13CO_J1_0
co110_13CO_C18O_multi_window / C18O_J1_0
```

同じ recording group に 13CO と C18O の複数 window がある場合も、`windows` で分ければよい。


# v3.3追加: record.toml quicklook section 詳細

## 1. 設定の責務

Quicklook section は、データ出力・正式解析・観測制御を変えない。TP/RMS範囲、OTF spectrum integration、status profile、表示familyだけを持つ。

## 2. Matching優先順位

```text
product_id exact
  > stream_id + window_id
  > recording_group + window_id
  > window_id
  > family_id
  > quicklook.defaults
```

同順位で複数matchした場合はエラー。黙って後勝ちにしない。

## 3. 解決済みconfigの必須出力

```json
{
  "product_id": "2LL__13CO_J1_0",
  "family_id": "co110_13co",
  "tp_ranges_kms": [[-25.0, 25.0]],
  "tp_ranges_channel": [[2300, 3900]],
  "rms_ranges_kms": [[-100.0, -65.0], [65.0, 100.0]],
  "rms_ranges_channel": [[0, 900], [5200, 6143]],
  "range_clip_warning": false
}
```

## 4. NANTEN2例

`examples/recording_window_12co_NANTEN2_multi_with_quicklook_v3_3.toml` に、12CO J=2-1, 12CO J=1-0, 13CO J=1-0, C18O J=1-0 の group別設定例を入れた。


## v3.4 追加: repeat/radiopointing/skydip のquicklook設定

record.tomlのquicklook sectionには、出力形式や本解析に依存しない範囲で、観測者が理解しやすいQuicklook用パラメータを置く。

```toml
[quicklook.repeat]
default_accumulation_scope = "both"
default_view = "current_repeat"
show_repeat_boundaries = true
reset_status_per_repeat = false

[quicklook.modes.radiopointing]
scan_update = "integration_window"
point_update = "completed_on"
scan_integration_sec = 5.0
fit_product_scope = "sum_by_family"
fit_method_mvp = "centroid_plus_1d_gaussian"

[quicklook.modes.skydip]
x_axis = "airmass"
y_axis = "ta_sky_rough"
fit_enabled = true
fit_model = "single_slab_rough"
min_points_for_fit = 4
tau_warn_range = [0.0, 1.5]
residual_watch_k = 15.0
```

この設定はNECST制御の必須入力ではなく、QuicklookProducerが読むmetadataである。未指定の場合は安全なdefaultsを使う。


---

# v3.8 implementation notes appended for traceability



# v3.8 record.toml / runtime defaults 統合更新

## 原則

`recording_window.toml` に入れる Quicklook 設定は、recording group / window / line / product family に依存する設定に限定する。観測指示書を使わない runtime command である Skydip はここに入れない。

## file-based 観測用の Quicklook 設定

対象は OTF, PSW, Grid, RadioPointing である。設定は defaults と groups に分ける。

```toml
[quicklook.defaults]
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
psw_grid_spectrum_update = "completed_on"
repeat_accumulation_scope = "both"

[quicklook.modes.radiopointing]
scan_update = "integration_window"
point_update = "completed_on"
scan_integration_sec = 5.0
fit_product_scope = "sum_by_family"

[[quicklook.groups]]
recording_group = "co115_12CO_J1_0"
windows = ["12CO_J1_0"]
tp_ranges_kms = [[-40.0, 40.0]]
rms_ranges_kms = [[-150.0, -100.0], [100.0, 150.0]]
```

## Skydip runtime defaults

Skydip は observatory/runtime defaults として別ファイルに分離する。

```toml
[skydip_quicklook]
x_axis = "airmass"
y_axis = "ta_sky_rough"
fit_enabled = true
fit_model = "single_slab_rough"
min_points_for_fit = 4
tau_warn_range = [0.0, 1.5]
residual_watch_k = 15.0
```

この分離により、recording window 設定を line/product 用に保ち、Skydip の runtime 性を壊さない。
