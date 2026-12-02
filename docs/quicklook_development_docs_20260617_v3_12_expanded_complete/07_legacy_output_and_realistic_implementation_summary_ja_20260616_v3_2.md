# Legacy output spec / realistic implementation summary retained in v3.2

この文書は、2026-06-13/14時点の出力仕様と現実的実装計画を消さないための統合 appendix である。最新版の上位判断は v3.2 master plan と current_specs を優先する。

---

# Appendix A. necst_xffts_quicklook_output_spec_ja_20260614.md

# NECST/XFFTS 観測中 Quicklook 出力仕様案

作成日: 2026-06-14  
目的: XFFTS を用いた NECST 観測において、観測中および観測直後にユーザーが期待する quicklook 出力を定義する。  
位置づけ: 観測プログラム・分光記録プログラム・解析プログラムを改修する際の「出口仕様」。実装詳細よりも、観測者に何を見せるべきかを優先する。

---

## 1. 結論

観測中 quicklook は、**天体の強度図や正式較正を作る画面ではなく、XFFTS データが正常に取得されているかを短時間で判断する画面**にする。

観測中に必須とする出力は以下の 4 つである。

1. **各 product の最新 spectrum**  
   直近 chunk または直近 integration の平均スペクトル。

2. **各 product の累積 spectrum**  
   観測開始から現在まで、または current item までの累積平均スペクトル。

3. **各 product の Total Power 時系列**  
   指定 channel 範囲の分光計出力平均。HOT/OFF/ON/SKY/OTHER を含む全状態で表示する。

4. **各 product の ON 点 RMS / status**  
   簡単な chopper-wheel 型の粗い較正後に評価する RMS。原則として ON 点に対してのみ定義する。

観測中には、以下は原則として表示しない、または optional とする。

- 天体強度 map
- OTF gridded map
- Grid point intensity map
- final calibrated spectrum
- baseline fitting 結果
- formal skydip tau
- formal radio pointing fit
- cube / map 作成

これらは観測直後 quick analysis、または正式解析で扱う。

---

## 2. 用語と単位

### 2.1 product

Quicklook の最小単位は IF ではなく **product** とする。

product とは、表示・統計・品質判定を行う 1 本のスペクトル系列である。

例:

```text
IF01
IF02
IF03_SPW0
IF03_SPW1
1LU_SPW0
2RU_SPW0
```

1 IF が 1 スペクトルに対応する場合もあるが、record 設定により 1 IF が複数の spectral window に分割される場合がある。その場合は、それぞれを別 product として扱う。

### 2.2 family

frequency family は、同じ周波数設定・同じ線・同じ channel/velocity 解釈を持ち、quicklook 上で coadd してよい可能性がある product 群である。

例:

```text
family_12CO: 1LU_SPW0, 2RU_SPW0, 3LU_SPW0, ...
family_13CO: 1LU_SPW1, 2RU_SPW1, ...
```

ただし、**family coadd は設定で明示された場合のみ行う**。周波数設定や sideband、bandwidth、spectral window 定義が異なる product を自動推測で足してはいけない。

### 2.3 spectrum の種類

観測中 quicklook では以下を区別する。

```text
latest spectrum:
  直近 chunk または直近 integration の product spectrum。

cumulative spectrum:
  観測開始から現在まで、または指定 item 内での累積平均 spectrum。

family spectrum:
  coadd 可能な product を設定に従って足し合わせた代表 spectrum。
```

### 2.4 Total Power

Total Power は、指定 channel 範囲における **分光計出力の平均値**である。

- HOT, OFF, ON, SKY, OTHER すべての観測状態で定義する。
- 単位は最初は raw/count/arb. unit でよい。
- 必要に応じて K 相当値に変換してもよいが、観測中 quicklook では raw scale でも十分価値がある。

定義:

```text
TP_p(t) = mean over channel range W_TP of S_p(t, channel)
```

ここで p は product、t は chunk/integration、W_TP は設定で指定する channel 範囲である。

### 2.5 RMS

RMS は、指定 channel 範囲における粗い較正後スペクトルのノイズ指標とする。

重要な前提:

- RMS は **ON 点でのみ有効**とする。
- HOT/OFF/SKY 中には RMS は原則として定義しない。
- RMS は簡単な chopper-wheel 型の処理に基づく rough な指標であり、正式解析値ではない。
- RMS を計算する channel 範囲は TP とは独立に設定する。

定義の例:

```text
RMS_p(ON_i) = std over channel range W_RMS of T_rough,p(ON_i, channel)
```

`T_rough` は ON/OFF/HOT を用いた簡易較正スペクトルであり、正式 calibration ではない。

---

## 3. 観測中 Quicklook の基本画面

観測中の共通画面は以下の構成とする。

```text
[Header]
  観測状態、record 名、mode、進行状況、latest dump age、sync delay

[Main Spectrum]
  selected product/family の latest spectrum
  selected product/family の cumulative spectrum

[TP Monitor]
  product × time の Total Power monitor
  HOT/OFF/ON/SKY/OTHER を時系列上に明示

[Product Status]
  全 product の age, TP, RMS, dump 数, status

[Product Thumbnail]
  全 product の latest/cumulative spectrum thumbnail

[Optional / Mode-specific]
  radio pointing の offset-intensity
  skydip の airmass progress
  OTF の scan line progress
  grid の point progress
```

画面の主目的は、以下の判断を数秒以内に可能にすることである。

- 全 product が更新されているか。
- どの product が死んでいるか、低いか、ノイジーか。
- TP が HOT/OFF/ON の切り替えに応じて期待通り変化しているか。
- ON 点で RMS が妥当か。
- 最新 spectrum と累積 spectrum が大きく破綻していないか。

---

## 4. Header に表示する情報

Header は観測モードに依らず共通とする。

### 4.1 観測状態

```text
record_name
observation mode: PSW / Grid / OTF / RSky / Skydip / Radio pointing
state: running / completed / aborted / error
current OBSMODE: ON / OFF / HOT / SKY / OTHER
start time
elapsed time
```

### 4.2 進行状況

mode ごとに表示単位を変える。

```text
PSW:
  ON point index / total ON points

Grid:
  grid point index / total grid points
  current grid offset

OTF:
  scan line index / total scan lines
  current line label

Skydip:
  step index / total steps
  current elevation / airmass

Radio pointing:
  offset point index / total offset points
  current offset
```

### 4.3 システム状態

```text
latest dump age
spectrometer delay
quicklook sync delay
quicklook drop count
raw recording status
available disk capacity
```

ここで quicklook drop count は、quicklook 側が意図的に捨てた数であり、raw data drop とは別に扱う。

---

## 5. Spectrum 表示

### 5.1 selected product/family latest spectrum

メイン画面左側に表示する。

表示内容:

```text
x-axis: channel または velocity
 y-axis: raw output または rough T_A*
selected product/family
latest time
latest age
n_dump in latest chunk
current OBSMODE
TP
RMS if ON
```

観測中は channel 軸表示を基本とする。velocity 軸は可能なら併記してもよいが、必須ではない。

### 5.2 selected product/family cumulative spectrum

メイン画面右側に表示する。

表示内容:

```text
観測開始から現在までの累積 spectrum
または current item / current ON group の累積 spectrum
n_dump accumulated
accumulation start time
TP cumulative
RMS cumulative if ON-derived
```

latest spectrum と cumulative spectrum を並べることで、瞬間的な異常と累積的な品質の両方を確認できる。

### 5.3 product thumbnail spectrum

全 product の小さな spectrum thumbnail を下部に並べる。

推奨表示:

- 灰色: latest spectrum
- 黒または濃線: cumulative spectrum
- 枠色: status
  - 緑: OK
  - 橙: WARN
  - 赤: ALERT
  - 灰: OFF / no data / unused

product が多い場合は、family ごとに折りたたむ。

---

## 6. Total Power Monitor

### 6.1 位置づけ

Total Power monitor は観測中 quicklook の最重要表示の一つである。

理由:

- HOT/OFF/ON の切り替えが正しく行われているか確認できる。
- chopper や metadata の異常を検出しやすい。
- product ごとの出力低下・ジャンプ・飽和・停止が分かる。
- ON 点以外でも常に意味がある。

### 6.2 表示対象

全 product について表示する。

```text
x-axis: time
 y-axis: product
 color: Total Power value or normalized Total Power
```

ただし全 product の line plot を重ねると見にくいため、基本は heatmap とする。

### 6.3 HOT/OFF/ON の表示

TP monitor には必ず観測モードを重ねて表示する。

推奨表現:

```text
TP heatmap の下に OBSMODE bar を表示
または time axis の背景色として HOT/OFF/ON/SKY/OTHER を表示
```

例:

```text
Time  →
Mode:  HOT | OFF | ON | ON | ON | OFF | HOT | ON | ...
TP:    product × time heatmap
```

色の意味:

```text
ON    : green
OFF   : blue
HOT   : orange
SKY   : purple
OTHER : gray
UNKNOWN / NO_OBSMODE : dark gray or red hatch
```

### 6.4 TP の channel 範囲

TP channel 範囲は設定可能にする。

最低限、以下を設定できる必要がある。

```toml
[quicklook.windows]
total_power = [0, 4096]
```

複数範囲を許す場合:

```toml
[quicklook.windows]
total_power = [[0, 4096], [8192, 12288]]
```

ただし初期実装では単一範囲でよい。

### 6.5 正規化表示

TP heatmap は raw scale だけでは family/product 間の振幅差で見にくくなることがある。そこで表示上は次の選択を可能にする。

```text
raw TP
TP / rolling median
TP - rolling median
z-score relative to recent stable section
```

初期表示は `TP / median` または raw を選べるようにする。正式な異常判定は単純な閾値から始める。

---

## 7. RMS Monitor

### 7.1 位置づけ

RMS は ON 点の品質を表す指標であり、TP と同じ意味ではない。

重要:

```text
TP  : 全状態で有効
RMS : ON 点でのみ有効
```

この違いを UI 上でも明示する。

### 7.2 表示方法

RMS は常時大きな time series として表示する必要はない。初期表示は以下でよい。

```text
Product status table:
  latest ON RMS
  cumulative ON RMS
  RMS ratio
  number of valid ON points
  status
```

必要に応じて、折りたたみ表示として RMS heatmap を出す。

```text
x-axis: ON point index or time
 y-axis: product
 color: RMS or RMS/median
```

RMS heatmap は有用だが、観測中の主画面では too much になり得るため、初期状態では小さく表示するか、詳細タブに置く。

### 7.3 RMS の channel 範囲

RMS channel 範囲は必ず設定可能にする。

例:

```toml
[quicklook.windows]
rms = [[200, 800], [3200, 3800]]
line = [1800, 2200]
```

RMS は line free な範囲で評価する必要がある。line 範囲と RMS 範囲は分ける。

### 7.4 RMS が未定義の状態

HOT/OFF/SKY/OTHER 中は RMS は未定義とし、UI では以下のように表示する。

```text
RMS: --
RMS status: N/A
```

これを 0 や異常値として扱ってはいけない。

---

## 8. Product Status Table

全 product の状態を一覧できる table を表示する。

最低限の列:

```text
Product ID
Family
Latest Age
Current OBSMODE
TP latest
TP ratio
RMS latest ON
RMS cumulative ON
n_dump total
n_ON valid
Status
Reason
```

Status の例:

```text
OK
WARN_LOW_TP
WARN_HIGH_RMS
WARN_STALE
ALERT_NO_DATA
ALERT_SATURATION
N/A_UNUSED
```

Reason は人間が判断しやすい短い文字列にする。

例:

```text
IF03_SPW0: TP dropped to 0.23 × median
IF07_SPW1: RMS 3.5 × family median
IF12_SPW0: latest age 8.2 sec
```

---

## 9. Family / Coadd 表示

Product が多い場合、全 product を個別に見るだけでは観測者に負担がかかる。そのため、family 表示を用意する。

### 9.1 family card

```text
Family ID
Line name
Products included
Usable products / total products
Status
Latest family spectrum
Cumulative family spectrum
```

### 9.2 family coadd の条件

family coadd は設定に基づいて行う。

coadd 可能条件:

```text
same frequency_family_id
same coadd_group_id
coadd_allowed = true
compatible channel axis
compatible OBSMODE interpretation
```

自動推測で 12CO と 13CO を足すようなことはしてはいけない。

### 9.3 family 表示の目的

family 表示は代表表示であり、異常 product を隠してはいけない。

そのため、family spectrum の近くに必ず以下を表示する。

```text
used products
excluded products
WARN products
coadd rule
```

---

## 10. 観測モード別の追加表示

観測中 quicklook の基本は全 mode 共通とし、mode-specific な表示は最小限にする。

### 10.1 PSW

PSW では以下を追加表示する。

```text
current ON/OFF/HOT state
ON point index / total ON points
calibration group id
```

観測中に表示するもの:

```text
latest spectrum
cumulative spectrum
TP monitor with HOT/OFF/ON bar
ON RMS status
```

観測中に必須ではないもの:

```text
ON 点ごとの正式 calibrated spectrum
baseline fit
```

ON 点ごとの rough calibrated spectrum は観測直後 quick analysis で出す。

### 10.2 Grid

Grid では以下を追加表示する。

```text
current grid index
current offset
observed points / total points
```

観測中に表示するもの:

```text
current product/family latest spectrum
cumulative spectrum
TP monitor
ON RMS status
point progress
```

観測中に Grid map は必須ではない。天体強度図は観測直後 quick analysis で出す。

### 10.3 OTF

OTF では以下を追加表示する。

```text
current scan line
completed lines / total lines
scan direction
current scan block
```

観測中に表示するもの:

```text
latest chunk spectrum
cumulative spectrum
TP monitor
ON RMS status if definable
scan line progress
latest dump age
```

OTF map は観測中には不要。必要なら観測直後 quick analysis で簡易 map を作る。

### 10.4 RSky

RSky では以下を追加表示する。

```text
HOT/SKY state
HOT/SKY pair index
```

観測中に表示するもの:

```text
HOT/SKY TP transition
latest HOT spectrum
latest SKY spectrum
cumulative HOT/SKY spectrum
```

RMS は ON 点ではないため、通常は N/A とする。

### 10.5 Skydip

Skydip では以下を追加表示する。

```text
current elevation
current airmass
step index
HOT/SKY sequence
```

観測中に表示するもの:

```text
TP vs time with HOT/SKY mode bar
selected product/family latest spectrum
step progress
```

Skydip tau は観測直後 quick analysis で出す。観測中に出す場合は provisional と明記する。

### 10.6 Radio pointing

Radio pointing は mode-specific 表示が比較的重要である。

観測中に追加表示するもの:

```text
current offset
offset point index
selected family/product の offset vs total intensity
```

1D scan の場合:

```text
x-axis: offset along scan axis, e.g. ΔAz or ΔEl
 y-axis: total intensity in line/TP window
```

2D pattern の場合:

```text
x-axis: ΔAz
 y-axis: ΔEl
 color: total intensity
```

これは天体 map というより、pointing 用の測定点強度図である。観測中に表示してよい。

Gaussian fit は観測中には optional とし、表示する場合は `provisional pointing fit` と明記する。

---

## 11. 観測直後 Quick Analysis で出すもの

観測中 quicklook をシンプルにする代わりに、観測直後 quick analysis を充実させる。

### 11.1 共通 report

```text
record_name
observation mode
completed / aborted / error
product summary
family summary
OBSMODE counts
TP monitor summary
RMS summary
bad product list
stale/no-data product list
```

### 11.2 PSW

```text
ON 点ごとの rough calibrated spectrum
全 ON 点 coadd spectrum
ON 点ごとの line intensity
bad ON point list
product/family ごとの RMS summary
```

### 11.3 Grid

```text
grid point ごとの rough calibrated spectrum
grid point ごとの line intensity table
selected family の point map
bad point list
bad product list
```

Grid map は観測直後 quick analysis で初めて出す。

### 11.4 OTF

```text
scan line summary
scan line ごとの mean TP / RMS / n_dump
selected family の簡易 map or strip summary
bad line list
bad product list
```

OTF の正式 gridding は必須ではない。最初は scan line / chunk summary で十分である。

### 11.5 Skydip

```text
SKY output vs airmass
HOT-corrected skydip curve
provisional tau
fit residual
family/product ごとの tau consistency
```

### 11.6 Radio pointing

```text
offset vs intensity
provisional Gaussian fit
pointing offset
fit residual
family/product consistency
```

---

## 12. Quicklook 出力ファイルとして必要なもの

観測中 UI を成立させるには、少なくとも以下が必要である。

### 12.1 latest spectrum

上書き更新されるファイル。

```text
latest/products/<product_id>_latest.npz
latest/families/<family_id>_latest.npz
```

含める情報:

```text
product_id or family_id
record_name
current OBSMODE
metadata_position
metadata_id
time_start
time_stop
n_dump
spectrum_mean[channel]
TP
RMS if ON
finite_fraction
zero_fraction
status
```

### 12.2 cumulative spectrum

上書き更新でもよい。必要なら latest と同じファイル内に含める。

```text
spectrum_cumulative_mean[channel]
cumulative_n_dump
cumulative_start_time
```

### 12.3 TP time series

append 型または chunk 型で保存する。

```text
timeseries/tp_*.jsonl or tp_*.npz
```

含める情報:

```text
time
product_id
OBSMODE
TP
n_dump
metadata_id
```

### 12.4 RMS time series

ON 点のみ保存する。

```text
timeseries/rms_on_*.jsonl or rms_on_*.npz
```

含める情報:

```text
time or ON point id
product_id
RMS
RMS_channel_range
calibration_group_id
n_ON_dump
```

### 12.5 status

```text
latest_status.json
product_status.json
family_status.json
```

mutable file として頻繁に上書きする。

---

## 13. Sync 方針

Quicklook は解析 PC 側で表示する。そのため、解析 PC から分光計 PC へ pull する。

### 13.1 latest 同期

latest は上書き更新されるため、`--ignore-existing` は使わない。

```bash
rsync -a --delete \
  xffts:/data/xffts_quicklook/sessions/<record_name>/latest/ \
  /analysis/xffts_quicklook/sessions/<record_name>/latest/
```

`--delete` は latest directory に限定する。

### 13.2 time series / item history 同期

完成済み chunk は immutable とし、`--ignore-existing` を使う。

```bash
rsync -a --ignore-existing \
  --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/sessions/<record_name>/timeseries/ \
  /analysis/xffts_quicklook/sessions/<record_name>/timeseries/
```

### 13.3 status 同期

status は上書きされるため、通常 rsync とする。

```bash
rsync -a \
  xffts:/data/xffts_quicklook/current_session.json \
  xffts:/data/xffts_quicklook/latest_status.json \
  /analysis/xffts_quicklook/
```

---

## 14. 表示で誤解を避けるための注意

観測中 quicklook では、以下を明確に表示する。

```text
All spectra are rough quicklook products.
TP is raw/specified-channel spectrometer output and is valid for all OBSMODEs.
RMS is evaluated only for ON points using rough chopper-wheel calibration.
Final calibration, baseline subtraction, velocity regrid, and mapping are performed after the observation.
```

日本語 UI では次のような注記が良い。

```text
※ TP は指定チャンネル範囲の分光計出力であり、HOT/OFF/ON を含む全状態で表示します。
※ RMS は簡易 chopper-wheel 処理に基づく ON 点のみの指標です。
※ すべて観測中 quicklook 用の rough 値です。正式較正・基線処理・map 作成は観測後に行います。
```

---

## 15. 最終仕様まとめ

観測中 quicklook は、次の出力に絞る。

```text
必須:
  product latest spectrum
  product cumulative spectrum
  product TP time monitor for all OBSMODEs
  product ON RMS/status table
  OBSMODE bar on TP monitor
  configurable TP/RMS/line channel ranges

推奨:
  family latest/cumulative spectrum
  product thumbnail spectra
  product × time TP heatmap
  optional product × ON RMS heatmap
  radio pointing offset-intensity display

観測中には不要:
  sky intensity map
  OTF gridded map
  Grid map
  formal calibrated spectrum
  baseline fitting
  formal tau / pointing fit
```

この方針により、観測中 UI は単純になり、XFFTS の多 product 構成にも対応でき、観測後 quick analysis との役割分担も明確になる。



---

# Appendix B. necst_xffts_quicklook_realistic_implementation_plan_ja_20260613.md

# NECST v4 / XFFTS Quicklook 現実的実装案

作成日: 2026-06-13  
対象: `necst`, `neclib`, `necst-msgs`, `necstdb`, `xfftspy`, `sd_radio_spectral_fits` / `necst_v4_sdfits_converter`  
目的: 観測中および観測直後に、XFFTS 生データ取得を阻害せず、16 IF の品質を短時間で判断できる quicklook / quick analysis を実装するための現実的な指針。

---

## 0. 結論

現実的な最適案は、**分光計 PC で generic quicklook accumulator までは行い、mode-specific な解析は解析 PC で行う**構成である。

```text
観測プログラム:
  観測の意味を定義する。
  mode-specific metadata / recipe / item 境界を出す。
  スペクトル配列の数値解析はしない。

分光計 PC / SpectralData:
  XFFTS raw 記録を最優先する。
  raw 記録に使った spectrum から、非同期・低優先度で quicklook sidecar を作る。
  処理内容は generic accumulator に限定する。
  すなわち、OBSMODE / id / line_index / stream ごとの時間積分 full-resolution spectrum と少数の統計量を出す。
  calibration, baseline fitting, tau fit, pointing fit, map 作成はしない。

解析 PC:
  fixed quicklook root を自動 pull sync する。
  sidecar と observation plan/events を join する。
  PSW, Grid, OTF, RSky, Skydip, Radio pointing それぞれの quicklook / quick analysis を行う。
  観測後は raw 完成データを同期し、converter を一度だけ実行して SDFITS report を作る。
```

この案は、次の理由で現実的である。

```text
1. 分光計 PC 上の追加処理は、時間方向の単純加算と少数統計量に限定される。
2. channel 方向の情報は保存時に捨てない。
3. quicklook が遅れても raw 記録を待たせない構造にできる。
4. 解析 PC は raw tail や追記中 raw file を直接読まなくてよい。
5. PSW/Grid/Skydip/Radio pointing の観測直後解析が非常に簡単になる。
6. OTF も scan line / time chunk ごとの状態確認が可能になる。
7. 観測モード追加時も、分光計 PC 側は generic accumulator のままでよい。
```

最重要原則は以下である。

```text
Quicklook は raw 記録より常に低優先度である。
Quicklook の遅延、drop、disk full、network failure、解析 PC 停止は、観測継続と raw 記録に影響してはならない。
```

---

## 1. 前提と現行コードから見た制約

### 1.1 XFFTS 取得経路

現行の分光取得は概ね次の構造である。

```text
XFFTS driver thread
  -> io.data_queue
  -> SpectralData.fetch_data()
  -> SpectralData.data_queue
  -> SpectralData.record()
  -> Recorder.append()
  -> NECSTDBWriter._data_queue
  -> NECSTDB background writer
```

現行 `neclib/devices/spectrometer/xffts.py` では、driver 側 `data_queue` が満杯のとき、古いデータを捨てて `Dropping the data due to low readout frequency.` を出す構造である。したがって、`SpectralData.fetch_data()` / `record()` の timer が遅れると、本データ取得に影響しうる。

一方で、現行 `SpectralData` には既に以下の仕組みがある。

```text
- fetch_data() は XFFTS queue を non-blocking に drain する。
- record() は 0.02 sec timer で data_queue から batch を取り raw record する。
- stream() は 1 sec timer で quick_spectra を publish する。
- quick_spectra は Resize を使い、指定 channel range を n_samples=100 に縮約して出す。
- SpectrometerStatus は queue size, latest dump age, metadata_position/id, qlook channel range などを出す。
- observation_progress.json / observation_plan.json / observation_events.jsonl が既に存在する。
```

つまり、quicklook の土台は既にある。しかし、`quick_spectra` は表示用の downsampled spectrum であり、観測直後解析の入力としては情報が足りない。そこで、**表示用 quick_spectra とは別に、保存・同期・観測直後解析用の quicklook accumulator sidecar** を追加するのが現実的である。

---

## 2. 実装判断: 分光計 PC で何を行うか

### 2.1 分光計 PC で行うべきこと

分光計 PC では、raw 記録時点で確実に分かる情報と、後処理を大きく簡単にする軽量な集計だけを行う。

```text
実施する:
  - stream / board / OBSMODE / metadata_id / line_index の保持
  - 時間方向の積分
  - native-channel full-resolution spectrum の平均
  - total power / line window mean / finite fraction / zero fraction など少数統計量
  - dump count / record index / time_start / time_stop
  - quicklook drop count / queue backlog / chunk write status
  - fixed quicklook root への immutable chunk 出力
```

ここで重要なのは、**channel 方向には保存時 binning しない**ことである。

channel binning は bandpass ripple, narrow spur, 狭線成分、edge 異常を見えにくくする。観測中に削るべき次元は channel ではなく時間である。

保存する主量は以下である。

```text
S_s,U(c) = mean_{t in U} R_s(t,c)
```

- `s`: stream / IF
- `U`: analysis unit。PSW/Grid では ON 点または HOT/OFF item、OTF では数秒 chunk または scan line chunk、Skydip では elevation step。
- `c`: native channel

### 2.2 分光計 PC で行わないこと

以下は解析 PC に置く。

```text
実施しない:
  - formal calibration
  - baseline fitting
  - VLSRK regrid
  - coordinate transform を伴う map/cube 作成
  - OTF gridding
  - Skydip tau の正式 fit
  - Radio pointing Gaussian fit
  - IF 間 gain correction
  - final SDFITS report
```

理由は、これらは観測文脈、座標、HOT/OFF 対応、baseline window、線速度範囲などに依存し、分光計 PC の本来責務ではないためである。

### 2.3 「保守的すぎない」境界

分光計 PC で何もしない案は安全だが、以下の点で運用と実装を難しくする。

```text
- 解析 PC が追記中 raw file を tail したくなる。
- raw sync と quicklook sync が混ざる。
- ON/OFF/HOT/line_index と spectrum の対応付けを後から復元する必要がある。
- PSW/Grid の ON 点ごとの quick spectrum がすぐ出ない。
- Skydip の elevation step ごとの曲線が作りにくい。
- Radio pointing の offset 点ごとの強度確認が遅れる。
```

したがって、**generic accumulator までは分光計 PC で行う**のが現実的である。ただし、mode-specific 解析は解析 PC へ逃がす。

---

## 3. 推奨アーキテクチャ

### 3.1 全体構成

```text
[観測プログラム]
  observation_plan.json
  observation_events.jsonl
  observation_progress.json
  quicklook_recipe.json or manifest section
        |
        | metadata_position / metadata_id / line_index / section_kind
        v
[分光計 PC: SpectralData]
  XFFTS raw record  -----------------------> NECSTDB raw data
        |
        | non-blocking submit_nowait
        v
  QuicklookAccumulator worker  ------------> /data/xffts_quicklook/sessions/<session>/...
        |
        | rsync pull from analysis PC
        v
[解析 PC]
  live viewer
  sidecar quick analysis
  raw sync after done
  converter -> SDFITS report
```

### 3.2 分光計 PC 側の絶対条件

```text
- submit_nowait() は待たない。
- queue full なら quicklook packet を捨てる。
- drop count を status に出す。
- worker が落ちても raw record は止めない。
- chunk write error でも raw record は止めない。
- disk full 時は quicklook を自動停止し、raw に影響させない。
- quicklook は site toml で完全に無効化できる。
- quicklook は default enabled にしてよいが、safety fallback を必須にする。
```

「default enabled にしてよい」とする理由は、運用上 quicklook は常に欲しいからである。ただし、実装上は以下の自動 fallback を入れる。

```text
Level 0: quicklook off
Level 1: scalar time series only
Level 2: full-resolution spectrum chunk every 30 sec
Level 3: full-resolution spectrum chunk every 10 sec
Level 4: full-resolution spectrum chunk every 5 sec
```

通常は Level 3 から始める。問題がなければ Level 4 へ進める。

---

## 4. QuicklookAccumulator の現実的仕様

### 4.1 入力 packet

`SpectralData.record()` で raw record に使った spectrum から、次の最小情報を worker queue に渡す。

```text
time_unix
received_time_unix or spectrometer_time string
stream key
board_id
stream_id if active spectral setup is available
spectral_data
metadata_position
metadata_id
section_kind
section_label
line_index
line_label
recording_setup_hash if available
record_path/session_id
```

注意:

```text
- record() 内で np.savez しない。
- record() 内で calibration しない。
- record() 内で file I/O しない。
- record() 内で queue.put(block=True) しない。
```

### 4.2 packet のコピー問題

`spectral_data` を queue に入れるとき、配列コピーが負荷になる可能性がある。一方で、参照だけ渡して後で元データが変化するのも危険である。

現実的な実装順は次である。

```text
実装 1:
  spectral_data を np.asarray(..., dtype=np.float32) にして queue へ渡す。
  queue maxsize を小さくし、memory 増加を防ぐ。

実装 2:
  raw record 用に sliced_data を作る active stream path と統合し、
  stream 単位で必要な spectrum だけを accumulator に渡す。

実装 3:
  高負荷時は scalar-only mode に degrade する。
```

最初から zero-copy にこだわりすぎない方がよい。実装の複雑化の方が危険である。ただし queue maxsize は必ず制限する。

推奨初期値:

```text
quicklook_queue_maxsize = 4
quicklook_chunk_sec = 10
quicklook_level = 3
quicklook_output_dtype = float32
quicklook_sum_dtype = float64 or float32 configurable
```

`sum_dtype` は精度と負荷の兼ね合いである。通常は `float64` sum が安全だが、負荷が高ければ `float32` sum でも quicklook としては許容される。

### 4.3 grouping key

分光計 PC 側は mode-specific な意味を深く知らない。単に以下で group する。

```text
group_key = (
  session_id,
  stream_id,
  metadata_position,
  metadata_id,
  line_index,
  chunk_index,
)
```

ただし、OTF のように `metadata_id` が scan block 全体で同じになる場合は、`line_index` と `chunk_index` が重要である。

推奨:

```text
PSW/Grid/RSky/Skydip/Radio pointing:
  metadata_id / item_id が変わるまで積分。
  item が終了したら flush。

OTF:
  line_index と chunk_sec で分割。
  長い scan line は 5〜10 sec chunk に分ける。
```

### 4.4 flush trigger

```text
- chunk_sec 経過
- metadata_position が変わった
- metadata_id が変わった
- line_index が変わった
- observation/session done
- recorder stop
- queue backlog / degradation 発生
```

item 終了 event を観測プログラムから直接受けるのが理想だが、初期実装では metadata change と time chunk で十分である。

### 4.5 出力形式

固定 root を使う。

```text
/data/xffts_quicklook/
  current_session.json
  status.json
  sessions/
    <session_id>/
      manifest.json
      observation_plan.json
      observation_events.jsonl
      observation_progress.json
      spectra/
        spec_000001.npz
        spec_000002.npz
      timeseries/
        ts_000001.jsonl
        ts_000002.jsonl
      done.flag
      abort.flag
      error.flag
```

`spectra/*.npz` は完成後不変とする。

推奨 `spec_*.npz` arrays:

```text
stream_id            string array or integer index
position             string array or integer index
metadata_id          string array or integer index
line_index           int32
chunk_index          int32
time_start_unix      float64
time_stop_unix       float64
n_dump               int32
record_first         int64, optional
record_last          int64, optional
spectrum_mean        float32 [entry, channel]
spectrum_count       int32 or int16 [entry], optional
finite_fraction      float32 [entry]
zero_fraction        float32 [entry]
mean_total_power     float32 [entry]
mean_line_window     float32 [entry], optional
```

`manifest.json` には以下を入れる。

```json
{
  "schema_version": "xffts_quicklook_v1",
  "session_id": "...",
  "record_name": "...",
  "created_utc": "...",
  "quicklook_root": "/data/xffts_quicklook",
  "channel_axis": "native_channel",
  "channel_binning": "none",
  "chunk_sec": 10.0,
  "streams": [],
  "recording_setup_hash": "...",
  "observation_type": "otf|grid|psw|rsky|skydip|radio_pointing",
  "quicklook_level_initial": 3
}
```

---

## 5. データ量と負荷の見積もり

### 5.1 spectrum sidecar サイズ

例: 16 IF, 32768 channel, float32 の 1 chunk あたり。

```text
16 * 32768 * 4 byte = 2,097,152 byte ≈ 2.0 MB
```

chunk 間隔ごとの転送量:

```text
5 sec chunk  : 約 0.4 MB/s, 約 1.4 GB/hour
10 sec chunk : 約 0.2 MB/s, 約 0.7 GB/hour
30 sec chunk : 約 0.07 MB/s, 約 0.24 GB/hour
```

これは raw 本体に比べれば小さい。したがって、問題は network 転送量よりも、**分光計 PC 上での配列加算、queue memory、file write のタイミング**である。

### 5.2 CPU 負荷

16 IF, 32768 channel の 1 dump は約 52 万 channel sample である。

```text
16 * 32768 = 524,288 sample/dump
```

dump rate が 1 Hz なら 52 万 sample/sec、10 Hz なら 524 万 sample/sec の単純加算である。NumPy の vectorized 加算なら現実的な範囲である。ただし Python loop と配列変換を雑に書くと負荷が増える。

推奨:

```text
- stream/board ごとに np.asarray(dtype=np.float32) する。
- sum は NumPy 配列で保持する。
- per-channel Python loop は禁止。
- 1 dump ごとの file write は禁止。
- chunk flush は worker thread で行う。
```

---

## 6. 観測プログラムが担当すること

観測プログラムはスペクトル配列を処理しない。担当は **観測文脈の明示**である。

### 6.1 共通 metadata

`observation_plan.json` / `observation_events.jsonl` / `observation_progress.json` に次を追加・整理する。

```text
record_name
session_id
observation_type
quicklook_profile
item_id
calibration_group_id
metadata_position
metadata_id
line_index
line_label
expected_start_unix
expected_stop_unix
integration_sec
done / abort / error state
```

`metadata_id` は `string<=16` 制約があるため、詳細情報を詰め込みすぎない。詳細は plan/events 側に持たせ、`metadata_id` は join key として使う。

### 6.2 quicklook recipe

観測プログラムは mode-specific quicklook recipe を出す。これは解析 PC が quick analysis を行うための契約である。

例:

```json
{
  "quicklook_profile": "grid_point_calibrated",
  "line_windows": [{"name": "12CO", "ch_start": 1200, "ch_stop": 2400}],
  "baseline_windows": [
    {"ch_start": 100, "ch_stop": 800},
    {"ch_start": 2800, "ch_stop": 3400}
  ],
  "calibration_policy": "rough_hot_off",
  "map_policy": "point_map"
}
```

ここで channel window は native channel でよい。VLSRK window は converter 後の正式 report で扱う。

---

## 7. mode-specific quicklook の現実的仕様

### 7.1 RSky

#### 観測プログラム

```text
quicklook_profile = rsky_hot_sky
item_id = rsky_<n>_hot / rsky_<n>_sky
metadata_position = HOT / SKY
metadata_id = short item id
```

#### 分光計 PC

```text
HOT item ごとの full-resolution integrated spectrum
SKY item ごとの full-resolution integrated spectrum
total power / finite_fraction / n_dump
```

#### 解析 PC quick analysis

```text
HOT/SKY spectrum
HOT-SKY stability
IFごとの total power time series
rough Tsys indicator
bad IF 判定
```

### 7.2 Skydip

#### 観測プログラム

```text
quicklook_profile = skydip_tau
item_id = skydip_hot_before, skydip_sky_<el>, skydip_hot_after
metadata_position = HOT / SKY
metadata_id = short item id
el_deg
airmass = 1/sin(el)
step_index
```

#### 分光計 PC

```text
HOT/SKY step ごとの integrated spectrum
```

#### 解析 PC live / post-run

観測中:

```text
SKY total power vs airmass
HOT/SKY 取得状況
IFごとの出力異常
```

観測直後:

```text
HOT 補正を含む provisional skydip curve
provisional tau fit
fit residual
IFごとの tau dispersion
```

`tau` は観測中も出せるが、表示名は必ず `provisional` とする。

### 7.3 PSW

#### 観測プログラム

```text
quicklook_profile = psw_point_calibrated
calibration_group_id
ON point id
OFF/HOT id
metadata_position = ON/OFF/HOT
metadata_id = item id
```

#### 分光計 PC

```text
ON/OFF/HOT item ごとの full-resolution integrated spectrum
```

#### 解析 PC quick analysis

```text
ON点ごとの rough calibrated spectrum
ON点ごとの line intensity
全ON coadd spectrum
bad ON point / bad IF list
```

PSW は最も sidecar の効果が大きい。ON/OFF/HOT が item ごとに積分済みであれば、観測直後に spectrum を素早く出せる。

### 7.4 Grid

#### 観測プログラム

```text
quicklook_profile = grid_point_calibrated_map
grid_x, grid_y
offset_x, offset_y
calibration_group_id
metadata_position = ON/OFF/HOT
metadata_id = point id
```

#### 分光計 PC

```text
grid point ごとの ON integrated spectrum
対応する OFF/HOT integrated spectrum
```

#### 解析 PC quick analysis

```text
点ごとの rough calibrated spectrum
点ごとの line intensity
point map
bad point list
IFごとの map comparison
```

初期実装では regridding は不要である。point map で十分に観測品質を判断できる。

### 7.5 OTF

#### 観測プログラム

```text
quicklook_profile = otf_scanline_summary
scan_block_id
line_index
line_label
scan_direction
calibration_group_id
chunk_sec recommendation
```

#### 分光計 PC

```text
line_index と chunk_index ごとの integrated spectrum
または 5〜10秒 time chunk ごとの integrated spectrum
total power time series
n_dump / gap indicator
```

#### 解析 PC quick analysis

```text
scan line ごとの mean spectrum
scan line ごとの mean total power
line window intensity vs time / line index
bad scan line list
optional rough low-resolution map
```

OTF で最初から live map を必須にしない。map は Stage 2 以降でよい。最初は scan-line summary と time series が重要である。

### 7.6 Radio pointing

#### 観測プログラム

```text
quicklook_profile = radio_pointing_fit
axis = az/el/x/y
offset
reference position
calibration_group_id
metadata_id = pointing point id
```

#### 分光計 PC

```text
offset point ごとの integrated spectrum
```

#### 解析 PC quick analysis

```text
offset vs intensity
Gaussian fit
pointing offset
fit residual
IFごとの consistency
```

Radio pointing は観測直後に結果が欲しいため、quick analysis の優先度が高い。

---

## 8. Quicklook sync の現実的仕様

### 8.1 pull sync を採用する

解析 PC から分光計 PC へ `rsync pull` する。

```text
採用: analysis PC -> xffts PC へ取りに行く
不採用: xffts PC から analysis PC へ push する
```

理由:

```text
- 解析 PC が停止しても分光計 PC は待たない。
- 分光計 PC に network retry を持たせない。
- 分光計 PC の観測プロセスと sync を完全分離できる。
- sync daemon は解析 PC 側 systemd service として管理できる。
```

### 8.2 immutable と mutable を分ける

完成後不変の chunk と、更新される status/progress は rsync 方法を分ける。

#### immutable chunk

対象:

```text
sessions/*/spectra/*.npz
sessions/*/timeseries/*.jsonl
sessions/*/done.flag
sessions/*/abort.flag
sessions/*/error.flag
```

同期:

```bash
rsync -a --ignore-existing \
  --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/sessions/ \
  /data/xffts_quicklook_mirror/sessions/
```

#### mutable status/progress

対象:

```text
current_session.json
status.json
sessions/<session>/manifest.json
sessions/<session>/observation_progress.json
sessions/<session>/observation_plan.json
sessions/<session>/observation_events.jsonl
```

同期:

```bash
rsync -a \
  xffts:/data/xffts_quicklook/current_session.json \
  xffts:/data/xffts_quicklook/status.json \
  /data/xffts_quicklook_mirror/

rsync -a \
  xffts:/data/xffts_quicklook/sessions/<session>/manifest.json \
  xffts:/data/xffts_quicklook/sessions/<session>/observation_progress.json \
  xffts:/data/xffts_quicklook/sessions/<session>/observation_plan.json \
  xffts:/data/xffts_quicklook/sessions/<session>/observation_events.jsonl \
  /data/xffts_quicklook_mirror/sessions/<session>/
```

### 8.3 自動 sync daemon

解析 PC 側に systemd service を置く。

```text
necst-quicklook-sync.service
```

動作:

```text
1. 1〜5秒ごとに current_session.json を pull。
2. current session が分かれば、その session の mutable files を pull。
3. spectra/timeseries chunk を --ignore-existing で pull。
4. done.flag / abort.flag / error.flag を検出したら post-run quick analysis を起動。
5. sync error は解析 PC 側ログに記録。分光計 PC へ影響させない。
```

擬似コード:

```text
while true:
  pull current_session/status
  session = read current_session
  if session:
      pull mutable session files
      pull immutable chunks --ignore-existing --exclude '*.tmp'
      if done/abort/error and not reported:
          run necst_quicklook_report session
  sleep interval
```

### 8.4 raw sync との分離

raw 本体は観測中に同期しない。観測終了後に別 job として同期する。

```text
観測中:
  quicklook root のみ自動 sync

観測終了後:
  raw completed を検出
  raw directory を rsync
  converter を実行
  SDFITS report を作成
```

raw 追記中 file を繰り返し sync しないことが重要である。

---

## 9. 観測直後 quick analysis

観測直後解析は 2 段階にする。

### 9.1 Stage A: sidecar quick report

入力:

```text
quicklook sidecar
observation_plan.json
observation_events.jsonl
observation_progress.json
manifest.json
```

出力:

```text
quicklook_report.html
quicklook_summary.json
if_timeseries.png
latest_spectra.png
mode_counts.csv
bad_if_points.csv
```

共通項目:

```text
- 観測完了 / abort / error
- stream / IF ごとの n_dump
- OBSMODE counts
- UNKNOWN / NO_OBSMODE counts
- finite_fraction / zero_fraction
- total power time series
- channel window mean time series
- latest integrated spectrum
- quicklook drop count
- sync latency
```

mode-specific:

```text
RSky:
  HOT/SKY spectrum, HOT-SKY stability, rough Tsys indicator

Skydip:
  SKY vs airmass, provisional tau fit, residual

PSW:
  ON点ごとの rough calibrated spectrum, coadd spectrum

Grid:
  点ごとの rough line intensity, point map, bad point list

OTF:
  scan-line summary, time chunk summary, optional rough coadd spectrum

Radio pointing:
  offset vs intensity, Gaussian fit, pointing offset
```

### 9.2 Stage B: raw -> converter -> SDFITS report

入力:

```text
completed raw NECSTDB
spectrometer config
observation plan/events
```

処理:

```bash
necst_v4_sdfits_converter --include-unknown ...
necst_v4_sdfits_qc_report ...
```

出力:

```text
SDFITS read success/failure
OBSMODE付き時系列
calibrated spectrum
baseline RMS
VLSRK axis
coordinate-aware plots
map/cube quicklook where applicable
```

Stage B は Stage A より遅くてよい。Stage A は観測直後の判断用、Stage B は正式解析前の検証用である。

---

## 10. 実装ステップ

### Phase 1: 観測 metadata / recipe の整理

安全で効果が大きい。最初に行う。

```text
- quicklook_profile を observation_plan.json に追加。
- item_id / calibration_group_id / line_index / grid index / skydip airmass / pointing offset を整理。
- metadata_id は短い join key として使う。
- 詳細情報は plan/events 側に出す。
```

### Phase 2: QuicklookAccumulator offline prototype

本番 recorder に入れる前に、raw または既存 spectrum stream から sidecar を後生成する CLI を作る。

```bash
necst_xffts_quicklook_build_offline \
  <raw_record_dir> \
  --progress-dir <progress_dir> \
  --out /data/xffts_quicklook/sessions/<session>
```

目的:

```text
- sidecar schema が妥当か検証する。
- PSW/Grid/Skydip/Radio pointing の quick analysis が本当に役に立つか確認する。
- データ量を実測する。
```

### Phase 3: 分光計 PC live QuicklookAccumulator

SpectralData に optional accumulator を追加する。

```text
- site toml で quicklook.enabled を指定。
- submit_nowait のみ record path に追加。
- worker thread で集計・chunk 出力。
- queue full は drop。
- status に ql_queue_size, ql_drop_count, ql_level を出す。
```

### Phase 4: 解析 PC sync daemon

```text
- current_session/status を pull。
- immutable chunk を --ignore-existing で pull。
- done.flag で Stage A report を自動起動。
```

### Phase 5: mode-specific quick analysis

優先順位:

```text
1. PSW/Grid: ON点ごとの rough calibrated spectrum, point map
2. Skydip: SKY vs airmass, provisional tau
3. Radio pointing: offset fit
4. RSky: HOT/SKY stability
5. OTF: scan-line summary
6. OTF: optional rough low-resolution map
```

### Phase 6: raw sync + SDFITS report

最後に正式寄りの report へつなぐ。

---

## 11. 実装時に避けるべきこと

```text
× record() 内で np.savez する。
× Recorder.append() の writers に重い quicklook writer を雑に追加する。
× quicklook_queue.put() で待つ。
× 1 dump ごとに file を作る。
× channel-binned spectrum だけを保存する。
× raw と quicklook を同じ同期 job で扱う。
× 解析 PC が追記中 raw file を直接読む。
× 分光計 PC で baseline fitting / map / tau fit / pointing fit を行う。
× quicklook output が disk full のとき raw 記録まで止める。
```

---

## 12. site toml 設定案

```toml
[console.quicklook]
root = "/data/xffts_quicklook"

[spectrometer.quicklook]
enabled = true
root = "/data/xffts_quicklook"
chunk_sec = 10.0
queue_maxsize = 4
initial_level = 3
min_free_gb = 20
output_dtype = "float32"
sum_dtype = "float64"
write_spectra = true
write_timeseries = true
line_windows = []
baseline_windows = []

auto_degrade = true
max_data_queue_size = 8
max_writer_queue_size = 1000
max_iowait_percent = 20.0
```

解析 PC 側:

```toml
[quicklook_sync]
enabled = true
source = "xffts:/data/xffts_quicklook"
destination = "/data/xffts_quicklook_mirror"
interval_sec = 2.0
rsync_bwlimit = 0
run_post_report_on_done = true

[quicklook_report]
output_root = "/data/xffts_quicklook_reports"
```

---

## 13. 安全性検証項目

live QuicklookAccumulator を入れる前後で必ず比較する。

```text
XFFTS driver:
  - Dropping the data due to low readout frequency count
  - data_queue size
  - last receive age

SpectralData:
  - data_queue_size_max
  - last_dump_age_sec
  - last_record_time age
  - record rate
  - missing_board_count

NECSTDBWriter:
  - writer queue size
  - oldest_wait_sec
  - peak_qsize

QuicklookAccumulator:
  - queue size
  - drop count
  - chunk write latency
  - degradation level
  - output bytes/sec

System:
  - CPU usage
  - iowait
  - disk free
  - disk write MB/s
  - network MB/s
```

合格条件:

```text
- quicklook ON/OFF で raw dump 欠落が増えない。
- XFFTS data_queue overflow が増えない。
- NECSTDB writer backlog が増え続けない。
- quicklook output disk full で raw 記録が止まらない。
- 解析 PC 停止時にも分光計 PC の queue/backlog が増えない。
- chunk 欠落があっても raw から後生成できる。
```

---

## 14. 現実的な最終判断

分光計 PC での仕事を最小化しすぎると、quicklook と運用が難しくなる。一方で、分光計 PC で mode-specific 解析まで行うと、XFFTS 取得と保守性を危険にする。

したがって、最終方針は次である。

```text
分光計 PC:
  raw 記録 + generic quicklook accumulator

観測プログラム:
  mode-specific metadata / recipe / item boundary

解析 PC:
  sync + mode-specific live/post-run quick analysis

観測後:
  raw sync + converter + SDFITS formal-ish report
```

この構成は、保守的すぎず、危険すぎない。分光計 PC では「後から解析 PC で必要になる spectrum の時間積分」を作るが、観測モード固有の解釈は解析 PC に置く。これにより、XFFTS 取得を守りながら、PSW/Grid/Skydip/Radio pointing/OTF の quicklook を現実的に実装できる。

---

## 15. 次に仕様書へ反映すべき差分

既存の `necst_observation_quicklook_mode_spec_ja_20260613.md` は、次のように修正するのがよい。

```text
修正 1:
  live full-resolution spectrum sidecar を「任意の将来案」ではなく、
  generic accumulator として初期実装候補に戻す。

修正 2:
  ただし分光計 PC 側は mode-specific 解析をしない、と明記する。

修正 3:
  sync は fixed quicklook root + analysis PC pull + immutable/mutable 分離を必須とする。

修正 4:
  observation program は quicklook_profile / calibration_group_id / geometry を出す責務とする。

修正 5:
  PSW/Grid/Skydip/Radio pointing の quick analysis は解析 PC 側 Stage A report として優先実装する。

修正 6:
  OTF live map は初期必須から外し、scan-line summary を初期必須とする。

修正 7:
  安全性検証項目と degradation policy を実装必須条件として追加する。
```

以上を次の改修仕様の基準とする。
