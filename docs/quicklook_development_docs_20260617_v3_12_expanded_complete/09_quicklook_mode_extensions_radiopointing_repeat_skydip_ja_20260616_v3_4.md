# Quicklook mode extensions: radiopointing, repeat scope, and skydipping UI v3.4

## 0. 目的

v2.24 UI案では、PSW/Grid/OTFを中心に long observation viewer、completed spectrum unit、Direct local/rsync mirror を定義した。しかし、実観測では以下が未実装または未定義だった。

1. radio pointing の scan 観測・point 観測の扱い
2. 観測指示書の repeat count を quicklook 上でどう平均・表示するか
3. skydipping を quicklook としてどう表示するか

本書は、この3点を既存UI案と矛盾しない形で追加定義する。

## 1. 共通定義

### 1.1 time base

- `observed_time_sec`: 実際の観測進行時刻。
- `available_time_sec`: QuicklookProducer/Viewer が読める complete record の最新時刻。
- `display_time_sec`: UIの描画に使う時刻。Direct localでは `observed_time_sec` と一致し、rsync mirrorでは `available_time_sec` に制限される。

すべての図、TP、OBSMODE、spectra、status は `display_time_sec` を基準に描画する。TP monitorとOBSMODE barは同一の時間軸 margin を使う。

### 1.2 spectrum update unit

Quicklook の `current spectrum` は dump ごとの即時表示ではなく、観測モードごとの完了単位で更新する。

| mode | subtype | current spectrum update unit |
|---|---|---|
| PSW | point | completed ON block |
| Grid | point | completed ON point |
| OTF | scan | completed OTF integration window |
| Radio pointing | scan | completed radio-pointing scan integration window |
| Radio pointing | point | completed pointing ON point |
| Skydip | elevation point | completed skydip sky point |

`all completed average` は、上記の completed unit の running mean であり、全履歴再加算は禁止する。

## 2. Radio pointing UI

### 2.1 scan型 radio pointing

scan型 radio pointing は、データ更新単位として OTF と同じ扱いにする。

- TP monitor: OTFと同じ all-product TP monitor。
- OBSMODE bar: HOT/OFF/ON/OTHER を同じ時間軸で表示。
- current spectrum: `radio_pointing_scan_integration_sec` ごとに完了した scan window。
- all completed average: completed scan windows の running mean。
- Raw reference spectra: TP monitor側に置く。
- Rough calibrated spectra: selected product と all-product thumbnails を表示。

追加表示として、radio pointing 専用 panel を置く。

#### Radio pointing scan panel

表示内容:

- scan coordinate: `scan_offset_arcsec` または cross-scan offset。
- intensity: selected product または configured product family の積分強度。
- fit: 1D Gaussian fitまたは簡易centroid。
- result: peak offset, FWHM, peak intensity, fit residual, fit status。

scanがAz方向/El方向など複数方向に分かれる場合は、directionごとに小さなpanelを分ける。

### 2.2 point型 radio pointing

point型 radio pointing は、PSW/Grid と同じ completed ON point 更新とする。

- current spectrum: completed pointing ON point。
- all completed average: completed pointing ON points の running mean。
- pointing panel: offset grid または offset sequence に対する integrated intensity。
- fit: 2D Gaussian / separable 1D fit / centroid のいずれか。MVPでは centroid + 1D cuts を推奨。

### 2.3 radio pointing の product選択

Radio pointing のfitに使う強度は、全productを一律に足すとは限らない。recording group / line family に依存するため、quicklook設定で選べるようにする。

- `selected_product`: UIで選択中の product のみ。
- `sum_by_family`: 同じ line/window family の usable products を足す。
- `configured_products`: quicklook設定で明示したproductだけ。

初期値は `sum_by_family` が観測者に分かりやすい。

## 3. Repeat count と accumulation scope

観測指示書に `repeat = n` がある場合、Quicklookには2つの正しい見方がある。

1. 1 repeatごとに独立に品質を見る。
2. n repeat 全体を1つの観測として感度・平均を評価する。

どちらか一方に固定すると運用上不便なので、UIとProducer内部状態では両方を扱う。

### 3.1 推奨UI

- `REPEAT`: `2 / 5` のような現在repeat番号。
- `ACCUMULATION`: `current repeat`, `all repeats`, `both`。
- `repeat boundary`: TP monitor上に縦線または薄い境界を表示。

### 3.2 accumulation scope

- `current_repeat`: 現在repeat内で完了したunitだけで average/status を作る。
- `all_repeats`: repeat 1..n の完了済みunitをすべて使う。
- `both`: Producerは両方のrunning mean/cacheを作り、Viewerで切替える。

初期推奨は `both` である。理由は、観測中はcurrent repeatで異常を見つけやすく、観測後はall repeatsで最終品質を確認しやすいため。

### 3.3 status判定

Product status は repeat scope と連動する。

- `current_repeat` status: 現在repeatだけの異常検出。
- `all_repeats` status: 最終平均品質の評価。
- sync lagやrepeat未到着は product warn に混ぜない。

### 3.4 Producer内部状態

running meanは scope別に保持する。

```text
mean_all[p]       += (current - mean_all[p]) / count_all[p]
mean_repeat[p, r] += (current - mean_repeat[p, r]) / count_repeat[p, r]
```

全履歴再計算は禁止する。

## 4. Skydipping UI

### 4.1 基本方針

SkydippingはPSW/Grid/OTFと異なり、目的がスペクトル線検出ではなく大気 opacity / sky brightness の確認である。そのため、メイン表示は spectra thumbnails ではなく、airmass依存性とfit結果に置く。

### 4.2 表示panel

#### Skydip main panel

- x軸: `airmass = 1 / sin(elevation)`。
- y軸: MVPでは `calibrated sky temperature rough [K]` または `normalized TP`。
- 点: completed skydip sky points。
- 線: rough opacity fit。
- 表示: current elevation, airmass, point count, tau rough, fit residual。

#### Product summary

- productごとの tau rough / residual / fit status を表形式または小さなsummary heatmapで表示。
- selected productは大きく表示。
- all-product spectra thumbnails は補助扱い。Skydipでは主役にしない。

#### Raw reference spectra

HOT/OFF/SKY のraw referenceはTP monitor側に置く。Skydipでは、HOT/OFFの更新不足やsky点の散らばりが重要なので、raw referenceの時刻も明示する。

### 4.3 fit model

MVPでは過度に物理モデルを複雑にしない。

```text
T_sky(A) = T0 + Tatm_eff * (1 - exp(-tau * A))
```

quicklookでは厳密な大気解析ではなく、以下を目的にする。

- airmassに対して単調な傾向が見えるか。
- 明らかな外れ点があるか。
- tau rough が非現実的でないか。
- fit residual が大きすぎないか。

fitに必要な点数が不足している場合は `waiting` と表示し、warnにはしない。

### 4.4 Skydip update unit

- current skydip point: completed sky point。
- all skydip fit: completed sky points に対する逐次更新。
- HOT/OFFが未更新の場合は、fit statusを `watch` にするが、product warnとは分離する。

## 5. record.toml quicklook section 追加案

```toml
[quicklook.defaults]
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
status_profile = "relative_by_window"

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

[[quicklook.groups]]
recording_group = "co115_12CO_J1_0"
windows = ["12CO_J1_0"]
tp_ranges_kms = [[-40.0, 40.0]]
rms_ranges_kms = [[-150.0, -100.0], [100.0, 150.0]]
radiopointing_fit = true
skydip_fit = true
```

## 6. Acceptance追加

### Radio pointing

- scan型ではOTFと同じintegration window単位でcurrent spectrumが更新される。
- point型ではcompleted ON point単位でcurrent spectrumが更新される。
- pointing fit panelに offset/intensity/fit result が表示される。
- fitに使うproduct scopeがUIまたはquicklook configで確認できる。

### Repeat

- repeat index `i/n` がsummaryに表示される。
- TP monitorにrepeat boundaryが見える。
- current repeat / all repeats の切替で、average countとRMSが論理的に変わる。
- `both`設定ではProducerが両方のrunning meanを持ち、全履歴再計算をしない。

### Skydip

- x軸がairmassである。
- y軸単位が明示される。
- completed sky pointだけがfitに入る。
- 点数不足時は waiting/watch であり、product warnにしない。
- tau rough / residual / fit status が表示される。

## 7. 実装優先順位

1. repeat metadataとaccumulation scopeをDataContractに入れる。
2. radio pointingを scan/point subtype に分ける。
3. skydip main panelを追加する。
4. record.toml quicklook sectionにrepeat/radiopointing/skydip設定を追加する。
5. simulator v2.25以降でこの3項目を可視化する。
