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



## v3.12 acceptance 追加項目

### Product selection pause option

`pause on product click` のチェック状態により、product selection のpause挙動が変わることを必須検証項目とする。

- checkbox ON: product dropdown / thumbnail / Product status row の選択で replay が停止する。
- checkbox OFF: product dropdown / thumbnail / Product status row の選択で replay は継続する。
- checkbox OFFでも、scenario / TP scale / range / time slider / data source mode 等の操作では replay は停止する。
- product selection の変更後、selected product の拡大spectrum, selected TP, status highlight が更新される。

### v3.10 staged update regression

v3.10の `spectraBundlePartial` / `STAGED_*` path が復活していないことを確認する。v3.10方式は、観測者視点で全product更新が遅すぎるため不採用である。

### Replay実動作

単にtimerが作られるだけでなく、timer callback実行後に `state.t` が進むことを確認する。v3.7で発生した「Playを押しても動かない」後退を再発させない。

### Long観測性能

v3.9型の性能検査を継続し、OTF_LONG後半で以下を記録する。

- TP overview 初回 / cache後時間
- selected spectrum 初回 / cache後時間
- selected incremental advance時間
- all-product catch-up時間

all-product catch-up が重い場合も、UIとして延々とstaged updatingを表示する方式には戻さない。改善する場合はQuicklookProducer側precomputeまたはWorker化を検討する。

<!-- This v3.8 expanded file preserves the full v3.5/v3.3 integrated body and integrates v3.8 changes inline at the top and end. -->

# 06 quicklook acceptance validation plan ja 20260617 v3 8 expanded integrated



# v3.8 acceptance 統合更新

## Replay 動作検証

従来の timer 生成確認だけでは不十分である。以下を必須 acceptance とする。

```text
1. Play replay を押す
2. timer callback を実行する
3. state.t が増えることを確認する
4. Pause replay を押す
5. timer が null になり、callback 実行後も state.t が増えないことを確認する
6. 再度 Play replay を押す
7. state.t が再び増えることを確認する
```

## UI responsiveness

Replay 中でも以下が即座に反応すること。

- Scenario select
- Product select
- TP scale
- TP view
- Range basis
- Spectrum integration sec
- Thumbnail click
- Product status row click

menu focus / pointerdown 時には replay を pause してよい。重要なのは operator が操作できない状態を作らないことである。

## TP/OBSMODE alignment

TP monitor, OBSMODE bar, selected TP は同じ time margin を使うこと。HOT/OFF/ON の位置が TP bin とずれて見える場合は不合格である。

## Status separation

Product status は product quality を示す。Sync status は data availability を示す。rsync lag や stale mirror によって product warn を立てない。

## Skydip

Skydip は `.obs` 観測指示書なしで成立すること。recording_window.toml の quicklook section に skydip 設定がなくても、runtime defaults と telemetry により airmass plot / HOT before-after / rough tau fit を表示できること。

## XFFTS boundary

QuicklookProducer は XFFTS recorder の取得経路に入らないこと。実データ接続試験では、recorder 単独と recorder+producer の timestamp gap / dropped spectra / CPU / I/O wait を比較すること。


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

# Quicklook acceptance / validation plan v3.2

作成日: 2026-06-16

---

## 0. 結論

合格条件は「動く」ではなく、次の三つである。

```text
1. 観測者が誤読しない。
2. 分光計PCに負荷をかけない。
3. データ到着遅延と装置異常を混同しない。
```

---

## 1. UI acceptance

### 1.1 時間軸

```text
[ ] All-product TP monitor に elapsed time tick がある。
[ ] OBSMODE bar と TP monitor の HOT/OFF/ON 位置が一致する。
[ ] Selected TP の横軸が elapsed time である。
[ ] 1時間超では h:mm:ss 表示が崩れない。
[ ] time label が OBSMODE 色帯に重ならない。
[ ] observed time と available data time が区別される。
```

### 1.2 Spectra

```text
[ ] calibrated spectra の横軸が velocity [km/s] である。
[ ] calibrated spectra の縦軸が T_A* rough [K] である。
[ ] 0 K baseline が見える。
[ ] tick が 1,2,5 × 10^n 系のきりの良い値である。
[ ] current は noisy、all completed average は平均で改善して見える。
[ ] current と all average は同じ completed spectrum stream から作られている。
[ ] all average は current の上に重ねて消えない。
[ ] PSW/Grid は completed ON block 後に更新する。
[ ] OTF は選択 integration window 完了後に更新する。
```

### 1.3 Product thumbnails/status

```text
[ ] thumbnails は全 product を表示する。
[ ] selected product だけ表示される状態は不可。
[ ] warning 表示は Product status と一致する。
[ ] status が全 product warn にならない。
[ ] warn/watch/unknown/ok の意味が UI で分かる。
[ ] sync lag で product warn が立たない。
```

### 1.4 Replay / interaction

```text
[ ] Pause replay で timer が止まる。
[ ] product click で必要に応じて pause する。
[ ] replay 中でも product 選択ができる。
[ ] OTF spectrum integration 秒数を変更できる。
```

---

## 2. Data source validation

### 2.1 Direct local

```text
[ ] observed_time = available_time。
[ ] sync_lag = 0。
[ ] incomplete tail を処理しない。
[ ] reader_cursor 以降だけ読む。
[ ] 分光計PC上でCPU/I/O負荷が許容範囲。
```

### 2.2 rsync mirror

```text
[ ] available_time <= observed_time。
[ ] plots/status/spectra は available complete records だけを使う。
[ ] sync_lag が表示される。
[ ] sync_lag は product warn に混ざらない。
[ ] rsync 停止時に stale/disconnected になる。
[ ] mirror_status.json は解析PCローカルに保存され、rsyncで上書きされない。
```

---

## 3. record.toml quicklook section validation

```text
[ ] [quicklook] が無い既存 record.toml でも defaults で動く。
[ ] group_id 重複を検出する。
[ ] product が複数 group に match したら error にする。
[ ] recording_group/window/stream が実在する。
[ ] velocity range が保存 window 外なら warning/error にする。
[ ] velocity range -> channel range が product ごとに解決される。
[ ] resolved config が product_catalog とは別に保存される。
```

---

## 4. 性能試験

最小試験:

```text
products = 23
observation duration = 90 min
DUMP_DT = 実metadata値。simulatorでは 0.1 s。
data source = direct local / rsync 5 s / bursty
```

合格目安:

```text
- TP overview 再描画が体感上重すぎない。
- OTF 5 s spectrum current 更新が追いつく。
- running mean 更新が O(nchan) で、履歴長に比例しない。
- rsync lag 5--10 s でも UI が破綻しない。
- 分光計PC上のProducerで観測取得に影響しない。
```

---

## 5. 実機前の offline prototype

```text
1. 既存 raw sample を読む。
2. product_catalog を lo_profile + recording_window から生成する。
3. quicklook section から TP/RMS range を解決する。
4. data contract v3.2 の directory を生成する。
5. viewer で v2.24 相当の画面を表示する。
```

この段階で、分光計PCには一切負荷をかけない。


---

# Appendix A. legacy quicklook_test_acceptance_plan_v1 retained

# NECST/XFFTS Quicklook Test and Acceptance Plan v1

作成日: 2026-06-15  
対象文書: `quicklook_user_output_contract_v1.md`, `quicklook_mvp_scope_v1.md`, `quicklook_data_contract_v1.md`  
対象開発: NECST/XFFTS 観測中 quicklook MVP v1  
目的: quicklook MVP v1 が、観測者の出口要求を満たし、かつ XFFTS raw 取得・NECSTDB 記録に悪影響を与えないことを、段階的に検証する。

---

## 0. 結論

Quicklook MVP v1 の試験は、**観測系に触らない offline prototype から始め、最後に分光計 PC 実機 dry run へ進む**。

最初から `SpectralData` や XFFTS 実機に組み込まない。まず、以下を順番に合格させる。

```text
Gate 0: 文書整合性確認
Gate 1: offline sidecar sample 生成
Gate 2: offline viewer/rendering 確認
Gate 3: sync simulation 確認
Gate 4: producer mock / load test
Gate 5: observation metadata extension 確認
Gate 6: spectrometer PC dry run
Gate 7: short observation rehearsal
```

MVP v1 の合格条件は次である。

```text
1. product latest spectrum が表示できる。
2. product cumulative spectrum が表示できる。
3. product × time の TP monitor が表示できる。
4. TP monitor に HOT/OFF/ON/SKY/OTHER/UNKNOWN が明示される。
5. product status table に latest age, n_dump, TP, finite_fraction, zero_fraction, status が出る。
6. quicklook file contract が data contract v1 に従っている。
7. latest は上書き同期、timeseries は immutable chunk 同期として動く。
8. `.tmp` を reader が読まない。
9. quicklook producer が詰まっても raw 記録を待たせない設計になっている。
10. 実機 dry run で quicklook ON による XFFTS drop / writer backlog / iowait の有意な悪化がない。
```

RMS、family coadd、map、formal calibration、SDFITS report 自動化は MVP v1 の合否に含めない。これらは v1.5 以降で評価する。

---

## 1. 前提文書

この試験計画は、次の 3 つを上位契約として扱う。

### 1.1 `quicklook_user_output_contract_v1.md`

ユーザーが期待する出力を定義する文書。

MVP v1 の出口は以下である。

```text
- product latest spectrum
- product cumulative spectrum
- product × time TP monitor
- OBSMODE bar
- product status table
```

TP は HOT/OFF/ON/SKY/OTHER すべてで有効である。RMS は ON 点のみの rough chopper-wheel 指標であり、MVP v1 では必須にしない。

### 1.2 `quicklook_mvp_scope_v1.md`

MVP v1 で実装する範囲と、意図的に後回しにする範囲を定義する文書。

MVP v1 では以下を実装する。

```text
- product_catalog
- latest spectrum
- cumulative spectrum
- TP timeseries
- OBSMODE bar
- product status
- fixed quicklook root
- offline prototype
```

以下は実装しない。

```text
- RMS の本実装
- Grid map
- OTF map
- Skydip tau
- Radio pointing fit
- formal calibration
- SDFITS report 自動化
```

### 1.3 `quicklook_data_contract_v1.md`

Producer と viewer の間の file/JSON/NPZ 契約を定義する文書。

試験では、最低限以下が contract に従っていることを確認する。

```text
/data/xffts_quicklook/
  current_session.json
  sessions/<session_id>/
    manifest.json
    product_catalog.json
    latest/
      product_latest.npz
      product_cumulative.npz
      product_status.json
    timeseries/
      tp_*.jsonl
    status.json
    flags/
      done.flag | abort.flag | error.flag
```

---

## 2. 用語と判定単位

### 2.1 product

Quicklook の最小表示・QC 単位。

```text
例:
  1LU_SPW0
  2RU_SPW0
  IF03_SPW1
```

1 IF が複数の spectral window に分割される場合は、各 spectral window を別 product とする。

### 2.2 latest spectrum

直近 chunk / 直近 integration の product spectrum。

```text
latest_spectrum[p, c]
```

### 2.3 cumulative spectrum

観測開始から現在まで、または MVP v1 では session 全体での累積 product spectrum。

```text
cumulative_spectrum[p, c]
```

MVP v1 では item ごとの cumulative は必須にしない。

### 2.4 TP

指定 channel window における raw spectrometer output の平均値。

```text
TP_p(t) = mean_{c in W_TP} S_p(t, c)
```

MVP v1 では raw scale / arbitrary unit でよい。

### 2.5 OBSMODE

TP sample に付随する観測状態。

```text
ON / OFF / HOT / SKY / OTHER / UNKNOWN / NO_OBSMODE
```

`UNKNOWN` / `NO_OBSMODE` は捨てずに表示する。

---

## 3. 全体試験ゲート

| Gate | 名称 | 観測系への影響 | 主目的 | 合否判定 |
|---|---|---:|---|---|
| 0 | 文書整合性確認 | なし | 契約の矛盾排除 | 手戻りなしで実装可能 |
| 1 | Offline sidecar sample | なし | data contract の妥当性 | sample sidecar が読める |
| 2 | Offline viewer | なし | 出口画面の妥当性 | dashboard が生成される |
| 3 | Sync simulation | なし | latest/chunk 同期の妥当性 | mirror が再現される |
| 4 | Producer mock/load | なし | queue/drop/atomic write | 詰まっても止まらない |
| 5 | Observation metadata | 低 | plan/progress と join 可能 | product/OBSMODE が対応する |
| 6 | Spectrometer dry run | 中 | XFFTS 取得への影響確認 | drop/backlog 悪化なし |
| 7 | Short observation rehearsal | 中 | end-to-end 確認 | 観測中表示と report が出る |

Gate 0〜4 は観測システム本体に手を入れる前に完了する。Gate 6 以降で初めて実機分光計 PC 上の負荷を見る。

---

## 4. Gate 0: 文書整合性確認

### 4.1 目的

3 つの上位文書の間に矛盾がないことを確認する。

対象:

```text
quicklook_user_output_contract_v1.md
quicklook_mvp_scope_v1.md
quicklook_data_contract_v1.md
```

### 4.2 確認項目

```text
[出口仕様]
- MVP v1 の必須表示が product latest / cumulative / TP / OBSMODE / status に絞られている。
- RMS は v1.5 扱いである。
- map / formal calibration / fit は MVP v1 の範囲外である。

[用語]
- IF ではなく product が最小単位である。
- product_id が全ファイルで同じ意味を持つ。
- family/coadd は MVP v1 では必須ではなく、catalog 内の拡張情報である。

[データ契約]
- product_latest.npz と product_cumulative.npz の shape が明確である。
- tp_*.jsonl が append-only / immutable chunk として扱われる。
- product_status.json は mutable である。
- latest directory は mutable である。
```

### 4.3 合格条件

```text
- 実装者が product_catalog, latest, cumulative, TP timeseries を迷わず作れる。
- viewer 実装者が必要 field を迷わず読める。
- RMS / map / SDFITS report を MVP v1 に入れるべきかで迷わない。
```

---

## 5. Gate 1: Offline sidecar sample test

### 5.1 目的

観測系に触らず、data contract v1 に従う sample sidecar を生成できることを確認する。

### 5.2 入力

どれか 1 つでよい。

```text
A. 既存 SDFITS
B. 既存 raw を読める場合は raw
C. 擬似 spectrum generator
```

最初は C でよい。ここで科学的正しさは問わない。file contract が正しく作れることを確認する。

### 5.3 生成するファイル

```text
/tmp/qlook_sample/
  current_session.json
  sessions/sample_psw_001/
    manifest.json
    product_catalog.json
    latest/
      product_latest.npz
      product_cumulative.npz
      product_status.json
    timeseries/
      tp_000001.jsonl
      tp_000002.jsonl
    status.json
    flags/
      done.flag
```

### 5.4 sample data 条件

最低限、以下のケースを含める。

```text
- product 数: 5, 16, 20 以上の 3 ケース
- 1 IF 1 product のケース
- 1 IF 2 product に分割されたケース
- OBSMODE: HOT, OFF, ON, SKY, OTHER, UNKNOWN
- 1 product の latest age が古いケース
- 1 product の TP が低下するケース
- 1 product の finite_fraction が悪いケース
```

### 5.5 検証項目

```text
- JSON が parse できる。
- NPZ が numpy.load で読める。
- product_catalog.products と NPZ の product_id が一致する。
- product_latest と product_cumulative の channel 数が一致する。
- TP timeseries に product_id, time, obsmode, tp がある。
- UNKNOWN / NO_OBSMODE が保持される。
```

### 5.6 合格条件

```text
- sample sidecar validator が PASS を出す。
- viewer が sample sidecar を入力として使える。
- `.tmp` が混ざっていても reader が無視する。
```

---

## 6. Gate 2: Offline viewer/rendering test

### 6.1 目的

観測者が期待する MVP v1 画面を、offline sidecar から生成できることを確認する。

### 6.2 入力

Gate 1 の sample sidecar。

### 6.3 出力

MVP v1 では、まず静的ファイルでよい。

```text
latest_dashboard.png
latest_dashboard.html  # optional
product_status.csv
product_status.json
```

### 6.4 dashboard の必須要素

```text
[Header]
- session_id / record_name
- state
- observation_type
- latest update time

[Spectrum]
- selected product latest spectrum
- selected product cumulative spectrum

[TP monitor]
- product × time TP heatmap または product ごとの TP panel
- OBSMODE bar
- HOT/OFF/ON/SKY/OTHER/UNKNOWN が識別できる

[Status]
- product_id
- family_id, if available
- latest_age_sec
- n_dump_latest
- n_dump_total
- tp_latest
- tp_ratio, if available
- finite_fraction
- zero_fraction
- status
- reason
```

### 6.5 合格条件

```text
- 16 product 以上でも画面が破綻しない。
- 1 IF 複数 product の場合でも product 単位で表示される。
- UNKNOWN / NO_OBSMODE が通常 ON/OFF/HOT に紛れない。
- product 異常が status table で分かる。
- selected product を変えて latest/cumulative を描ける。
```

---

## 7. Gate 3: Sync simulation test

### 7.1 目的

解析 PC 側の pull sync 方式で、latest / timeseries / status が正しく mirror されることを確認する。

### 7.2 前提

MVP v1 では、raw は同期対象にしない。

```text
sync target:
  quicklook root only

not sync target:
  raw NECSTDB during observation
```

### 7.3 sync 規則

```text
latest/:
  mutable。上書き同期する。

timeseries/:
  immutable chunk。--ignore-existing で追加同期する。

status.json:
  mutable。上書き同期する。

current_session.json:
  mutable。上書き同期する。

*.tmp:
  同期してもよいが reader は無視する。
  推奨は --exclude='*.tmp'。
```

### 7.4 試験シナリオ

```text
1. source quicklook root に session A を作る。
2. sync を実行する。
3. mirror 側で viewer が動く。
4. source 側の latest を更新する。
5. mirror 側 latest が更新される。
6. source 側に timeseries chunk を追加する。
7. mirror 側に追加される。
8. 既存 timeseries chunk は上書きされない。
9. source 側に .tmp を置く。
10. reader が .tmp を読まない。
11. done.flag を置く。
12. mirror 側で post-run trigger が検出できる。
```

### 7.5 合格条件

```text
- latest は更新される。
- immutable chunk は重複・破壊されない。
- status は更新される。
- .tmp を reader が読まない。
- sync が失敗しても source 側に副作用がない。
```

---

## 8. Gate 4: Producer mock / load test

### 8.1 目的

実機 XFFTS なしで、QuicklookProducer の queue, drop, atomic write, degradation が正しく動くことを確認する。

### 8.2 対象

```text
QuicklookSidecarWriter
QuicklookAccumulator
QuicklookProducer mock
```

### 8.3 入力

擬似 spectrum stream。

```text
n_product = 16 or 32
nchan = 4096, 32768
rate = 1 Hz, 5 Hz, 10 Hz equivalent
obsmode sequence = HOT/OFF/ON/ON/OFF/HOT/UNKNOWN
```

### 8.4 必須挙動

```text
- queue maxsize を超えたら quicklook packet を drop する。
- drop count を status に出す。
- writer worker が遅くても producer submit は block しない。
- file write は .tmp -> os.replace で行う。
- 1 dump 1 file にしない。
- latest は指定周期で上書きされる。
- TP timeseries chunk は指定周期で追加される。
- worker exception が raw 相当の main loop を止めない。
```

### 8.5 負荷条件

次を最低限試す。

```text
Case A: 16 products, 4096 channels, 1 Hz, 10 min
Case B: 16 products, 32768 channels, 1 Hz, 10 min
Case C: 16 products, 32768 channels, 10 Hz equivalent, 2 min
Case D: 32 products, 4096 channels, 1 Hz, 10 min
Case E: forced slow disk write
Case F: forced queue overflow
Case G: forced worker exception
```

### 8.6 合格条件

```text
- submit path が block しない。
- queue overflow 時に drop count が増える。
- latest/status/timeseries が contract 通り出る。
- worker exception 後も mock main loop が継続する。
- output directory full simulation で quicklook が停止または degrade し、main loop が継続する。
```

MVP v1 では absolute CPU 使用率の合格閾値は定めない。ただし dry run に進む前に、実機 PC で問題になりそうな実装、例えば per-channel Python loop や 1 dump 1 file がないことを code review で確認する。

---

## 9. Gate 5: Observation metadata extension test

### 9.1 目的

観測シーケンス側の plan/progress/events と quicklook sidecar が join 可能であることを確認する。

### 9.2 対象

```text
observation_plan.json
observation_events.jsonl
observation_progress.json
current_session.json
manifest.json
product_catalog.json
TP timeseries metadata_id / obsmode
```

### 9.3 mode 別確認項目

#### PSW

```text
- ON/OFF/HOT の区別が plan/events に出る。
- ON point index が分かる。
- calibration_group_id は MVP v1 では optional。
- TP timeseries の metadata_id と ON point が対応できる。
```

#### Grid

```text
- grid point index が出る。
- offset が出る。
- ON/OFF/HOT が区別される。
- TP timeseries と grid point が対応できる。
```

#### OTF

```text
- line_index が出る。
- scan line progress が出る。
- ON/OFF/HOT が区別される。
- TP timeseries と line_index が対応できる。
```

#### RSky

```text
- HOT/SKY が区別される。
- repetition/pair 相当の id が分かる。
```

#### Skydip

```text
- HOT/SKY が区別される。
- elevation が分かる。
- airmass は optional。
```

#### Radio pointing

```text
- offset point が分かる。
- axis / offset が分かる。
- TP timeseries と offset point が対応できる。
```

### 9.4 合格条件

```text
- 各 mode で、TP の各点が何の観測状態・何の item に属するか分かる。
- UNKNOWN / NO_OBSMODE があっても捨てずに report できる。
- viewer 側が mode-specific progress を header に表示できる。
```

---

## 10. Gate 6: Spectrometer PC dry run

### 10.1 目的

分光計 PC 上で quicklook producer を有効にしても、XFFTS raw 取得・NECSTDB 記録に悪影響がないことを確認する。

### 10.2 前提

この Gate に入る前に、Gate 0〜5 が完了していること。

### 10.3 測定項目

quicklook OFF と ON で比較する。

```text
XFFTS driver data_queue size
SpectralData.data_queue size
NECSTDBWriter queue size
latest_dump_age_sec
record rate
dump rate
quicklook_queue size
quicklook_drop_count
quicklook_write_error_count
CPU usage
memory usage
disk write MB/s
iowait
network MB/s
free disk capacity
```

### 10.4 log 監視項目

```text
Dropping the data due to low readout frequency
Sending dump failed
NECSTDB writer backlog warnings
quicklook queue full
quicklook worker exception
quicklook output disk full
```

### 10.5 試験シナリオ

```text
1. quicklook OFF で 10〜30 分記録する。
2. metrics と log を保存する。
3. quicklook ON Level 1 で 10〜30 分記録する。
4. metrics と log を保存する。
5. quicklook ON Level 2/3 で 10〜30 分記録する。
6. worker kill を試す。
7. quicklook output directory を書けない状態にする。
8. sync 停止状態で記録する。
```

### 10.6 合格条件

```text
[raw safety]
- quicklook ON で XFFTS raw drop が増えない。
- quicklook ON で NECSTDBWriter queue が増え続けない。
- quicklook worker kill で raw 記録が継続する。
- quicklook output write failure で raw 記録が継続する。
- sync 停止で raw 記録が影響を受けない。

[quicklook behavior]
- latest が更新される。
- TP timeseries が出る。
- status に quicklook_drop_count が出る。
- queue overflow 時に raw ではなく quicklook が drop する。
```

### 10.7 不合格時の対応

```text
- queue overflow が多い場合: chunk interval を長くする。
- CPU が高い場合: Level を下げる、scalar-only mode にする。
- iowait が高い場合: write interval を長くする、latest 更新頻度を下げる。
- NECSTDB backlog が増える場合: quicklook producer を無効化して原因を調査する。
```

---

## 11. Gate 7: Short observation rehearsal

### 11.1 目的

実際の観測モードで、end-to-end に quicklook が動くことを確認する。

### 11.2 対象観測

短時間でよい。

```text
PSW: HOT/OFF/ON が含まれる短い観測
Grid: 2x2 または 3x3 の短い grid
OTF: 2〜3 scan line の短い OTF
RSky: HOT/SKY 1〜2 repetition
Skydip: 少数 elevation step
Radio pointing: 少数 offset point
```

MVP v1 の合格には PSW/Grid/OTF を優先する。RSky/Skydip/Radio pointing は後続でもよいが、metadata が破綻していないかは確認する。

### 11.3 確認項目

```text
- current_session.json が作られる。
- product_catalog が作られる。
- latest spectrum が更新される。
- cumulative spectrum が更新される。
- TP monitor に HOT/OFF/ON/SKY/OTHER が表示される。
- product status table が更新される。
- done.flag が作られる。
- 解析 PC 側 mirror に同期される。
- latest_dashboard.png または HTML が更新される。
```

### 11.4 合格条件

```text
- 観測中に、全 product が更新されているか判断できる。
- TP monitor で HOT/OFF/ON の切り替えが見える。
- 1 product を意図的に異常風にした sample で status WARN/ALERT が出る。
- 観測終了後に sidecar summary が作れる。
- raw 記録は従来通り残る。
```

---

## 12. Acceptance criteria summary

MVP v1 を「実装完了」と呼ぶには、以下を満たす。

### 12.1 User output acceptance

```text
- Header に観測状態が出る。
- selected product latest spectrum が出る。
- selected product cumulative spectrum が出る。
- product × time TP monitor が出る。
- TP monitor に OBSMODE bar が出る。
- product status table が出る。
- UNKNOWN / NO_OBSMODE が見える。
```

### 12.2 Data contract acceptance

```text
- current_session.json が contract 通り。
- manifest.json が contract 通り。
- product_catalog.json が contract 通り。
- product_latest.npz が contract 通り。
- product_cumulative.npz が contract 通り。
- product_status.json が contract 通り。
- tp_*.jsonl が contract 通り。
- flags が contract 通り。
```

### 12.3 Safety acceptance

```text
- quicklook producer は raw 記録を block しない。
- queue full で quicklook drop する。
- worker failure で raw 記録が継続する。
- output directory failure で raw 記録が継続する。
- sync failure で分光計 PC が影響を受けない。
```

### 12.4 Operational acceptance

```text
- 解析 PC 側で自動または半自動 sync できる。
- latest は更新される。
- timeseries chunk は壊れない。
- viewer は mirror directory だけを見れば動く。
```

---

## 13. v1.5 以降の試験項目

MVP v1 の合格後に追加する。

### 13.1 ON RMS

```text
- ON/OFF/HOT の対応から rough RMS が計算できる。
- RMS は ON 点のみ表示される。
- HOT/OFF/SKY 中は RMS = N/A と表示される。
- RMS channel window が設定可能。
- RMS heatmap は optional。
```

### 13.2 family coadd

```text
- coadd_allowed=true の product だけを足す。
- 周波数設定が違う product を足さない。
- family latest / cumulative が出る。
- family coadd に使った product / 除外 product が表示される。
```

### 13.3 post-run sidecar report

```text
- summary.md
- product_status.csv
- tp_monitor.png
- latest_spectra.png
- obsmode_counts.csv
- bad_products.csv
```

### 13.4 SDFITS report

```text
- raw sync 後に converter を一度だけ実行する。
- SDFITS report を作る。
- sidecar report と矛盾がないか確認する。
```

---

## 14. 実装前 checklist

実装に入る前に、次を確認する。

```text
[documents]
- quicklook_user_output_contract_v1.md reviewed
- quicklook_mvp_scope_v1.md reviewed
- quicklook_data_contract_v1.md reviewed
- quicklook_test_acceptance_plan_v1.md reviewed

[offline]
- sample sidecar generator planned
- sample viewer planned
- validator planned

[safety]
- no file I/O in record() hot path
- no blocking queue put
- quicklook disable switch exists
- worker exception isolated
- output disk failure isolated

[operations]
- quicklook root path decided
- analysis PC mirror path decided
- sync user / ssh key policy decided
- disk retention policy drafted
```

---

## 15. 開発チケットへの分解案

この試験計画に従う場合、最初の実装チケットは次の順序にする。

```text
Ticket 1: quicklook schema validator
Ticket 2: offline sample sidecar generator
Ticket 3: offline dashboard renderer
Ticket 4: sync simulation script
Ticket 5: QuicklookAccumulator mock
Ticket 6: observation metadata extension prototype
Ticket 7: Spectrometer QuicklookProducer behind feature flag
Ticket 8: dry-run metrics collector
Ticket 9: end-to-end rehearsal script
```

Ticket 7 までは観測系への変更を最小限にする。Ticket 7 以降は feature flag を必須とする。

---

## 16. 最終判断

この試験計画の主眼は、**機能を増やすことではなく、迷わず安全に開発すること**である。

最初の成功条件は単純でよい。

```text
観測中に、各 product の最新 spectrum・累積 spectrum・TP monitor・status が見える。
それが raw 記録を壊さない。
```

この条件を満たすまで、RMS、map、formal calibration、SDFITS report 自動化へ進まない。

offline prototype は必須である。観測系に触る前に、data contract と画面が本当に使えることを確認する。



# v3.3追加: 回帰防止チェック

- OBSMODE barとTP heatmapの横軸一致。
- Direct local/rsync mirrorのavailable time基準。
- pause replayがtimerを確実に停止。
- statusが全warnにならない。
- thumbnailの装飾がstatus理由と一致。
- OTF spectrum integration window selectorが表示される。
- record.toml quicklook rangeがproductごとに解決される。
- sync lagがProduct warnに混ざらない。


## v3.3 explicit plot margin rule

`TP_TIME_MARGIN` は TP heatmap, OBSMODE timeline, selected TP が共有する plot-area margin である。product label 用の左余白と右paddingを全canvasで一致させ、HOT/OFF/ONの時刻位置ずれを禁止する。


## v3.4 Acceptance追加: radiopointing/repeat/skydip

### Radio pointing

- scan型radio pointingでは、current spectrumがOTFと同じintegration window完了時だけ更新される。
- point型radio pointingでは、current spectrumがcompleted ON point完了時だけ更新される。
- offset-intensity panelに、scan coordinateまたはpoint offset、integrated intensity、fit resultが表示される。
- fitに使うproduct scopeが `selected_product`, `sum_by_family`, `configured_products` のどれかとして明示される。

### Repeat count

- summaryに `repeat i/n` が表示される。
- TP monitor上にrepeat boundaryが表示される。
- accumulation scopeを `current_repeat` / `all_repeats` で切替えられる。
- `both`設定ではProducerがscope別running meanを保持し、全履歴再計算をしない。
- current repeatの異常とall repeatsの最終品質が混同されない。

### Skydipping

- skydip main panelのx軸はairmassである。
- y軸は `T_sky rough [K]` または `normalized TP` として単位が明記される。
- completed sky pointだけがfitに入る。
- tau rough、fit residual、fit statusが表示される。
- 点数不足はwaiting/watch扱いで、product warnには混ぜない。


---

# v3.8 implementation notes appended for traceability



# v3.8 acceptance 統合更新

## Replay 動作検証

従来の timer 生成確認だけでは不十分である。以下を必須 acceptance とする。

```text
1. Play replay を押す
2. timer callback を実行する
3. state.t が増えることを確認する
4. Pause replay を押す
5. timer が null になり、callback 実行後も state.t が増えないことを確認する
6. 再度 Play replay を押す
7. state.t が再び増えることを確認する
```

## UI responsiveness

Replay 中でも以下が即座に反応すること。

- Scenario select
- Product select
- TP scale
- TP view
- Range basis
- Spectrum integration sec
- Thumbnail click
- Product status row click

menu focus / pointerdown 時には replay を pause してよい。重要なのは operator が操作できない状態を作らないことである。

## TP/OBSMODE alignment

TP monitor, OBSMODE bar, selected TP は同じ time margin を使うこと。HOT/OFF/ON の位置が TP bin とずれて見える場合は不合格である。

## Status separation

Product status は product quality を示す。Sync status は data availability を示す。rsync lag や stale mirror によって product warn を立てない。

## Skydip

Skydip は `.obs` 観測指示書なしで成立すること。recording_window.toml の quicklook section に skydip 設定がなくても、runtime defaults と telemetry により airmass plot / HOT before-after / rough tau fit を表示できること。

## XFFTS boundary

QuicklookProducer は XFFTS recorder の取得経路に入らないこと。実データ接続試験では、recorder 単独と recorder+producer の timestamp gap / dropped spectra / CPU / I/O wait を比較すること。
