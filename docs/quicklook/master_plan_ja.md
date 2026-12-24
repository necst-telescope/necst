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



## v3.12 開発基準の要点

### 採用する実装基準

次段階の開発は、v3.12 simulator をUI・状態遷移・検証項目の基準とする。v3.12 は v3.9 の性能方針を基盤とし、v3.10 の staged update を採用しない。v3.10 の失敗は、selected product を早く出す一方で全product thumbnails/status が実用的な時間で揃わず、観測者が全体状況を把握できないことであった。したがって、今後の方針は「UIに長時間 updating を残してごまかす」のではなく、QuicklookProducer 側またはWorker/background precompute側で all-product cache を現実的な時間で準備する方向である。

### QuicklookProducerとの関係

v3.12 simulator は実XFFTS readerを含まない。XFFTSのデータ取得はあくまで XFFTS recorder が行い、QuicklookProducer は complete record を read-only で読む sidecar とする。Viewer の `pause on product click` は simulator / viewer の表示操作であり、Producerの状態やデータ処理を止めてはいけない。

### 実装で守るべき境界

- XFFTS recorder: データを取得・保存する主処理。Quicklookは介入しない。
- QuicklookProducer: 保存済みまたは追記中の complete record を低優先度で読む。
- QuicklookViewer: Producerのcompact outputまたはsimulator stateを描画する。
- Simulator replay: UI検討用の時間再生。実機の観測進行とは異なる。

### v3.12で追加されたUI検証の意味

`pause on product click` は観測者が replay を見ながら product を切り替えて比較したい場合に重要である。OFFの場合に毎回replayが止まると操作性が悪く、ONの場合に止まらないと意図せず時間が進んで比較しにくい。したがって、このチェックボックスは単なる飾りではなく、acceptance対象のUI仕様である。

<!-- This v3.8 expanded file preserves the full v3.5/v3.3 integrated body and integrates v3.8 changes inline at the top and end. -->

# 01 necst quicklook development master plan ja 20260617 v3 8 expanded integrated



# v3.8 統合更新（2026-06-17）: 実装済み simulator を基準にした開発方針

## 位置づけ

本節は、v3.3/v3.5 までの設計文書を置き換える短い追記ではない。v3.8 simulator で実際に確認した UI 挙動、失敗した実装、修正した実装、今後の実データ接続で守るべき境界条件を、今後の開発基準として統合するための節である。

v3.8 は、以下の観点では現時点の Quicklook Simulator の基準版である。

- OTF / Grid / PSW / RadioPointing / Skydip の mode semantics を一つの UI で確認できる。
- RadioPointing は scan 型と point 型を分けている。
- repeat count に対して current repeat / all repeats / both の考え方を導入している。
- Skydip は `.obs` 観測指示書を用いない runtime command として扱う。
- Direct local と rsync mirror の data source mode を UI 上で切り替えられる。
- observed time と available data time を分け、sync lag を Product status へ混ぜない。
- replay について、Play で時刻が進む、Pause で止まる、再度 Play で進むことを timer callback 実行まで含めて検証している。

## v3.8 までに実際に起きた UI 後退と再発防止

今回の simulator 開発では、単に機能が足りないだけではなく、次のような後退が実際に発生した。これらは今後の acceptance に残し、実装時の「見た目確認済み」や「timer が作られた」だけで合格にしてはならない。

### TP monitor と OBSMODE bar の横軸不一致

TP heatmap は product label 用の左余白を持つが、OBSMODE bar が異なる左余白で描画されたため、HOT/OFF/ON の位置が TP monitor とずれて見えた。これは完全な不具合であり、Quicklook として許容できない。

今後は、時間軸を共有する描画要素は必ず共通の plot margin を使う。

```text
TP_TIME_MARGIN = { left: product_label_width, right: right_padding }
```

この margin は以下に共通適用する。

- All-product TP monitor
- OBSMODE timeline
- Selected product TP versus time
- sync/data availability overlay
- repeat boundary overlay

### thumbnail の黄色枠と warning の混同

一部 product が黄色枠で囲われ、warning に見えたが、Product status 上の warn と一致していなかった。原因は、古い `product.warn` metadata を thumbnail border に使っていたことである。

今後の原則は以下とする。

- thumbnail border は選択 product のみを示す。
- warning / watch / unknown は Product status table と必要なら小さな status badge に限定する。
- 同じ意味の色を複数の独立ロジックで使わない。

### Product status が全行 warn になる問題

current spectrum の RMS を現実的に悪くした後も、固定しきい値で warn 判定していたため、すべての product が warn になり得た。これは operator に情報を与えない。

今後は、短時間 current RMS だけで warn を立てない。主判定は all completed average RMS と family 内相対評価を基本とし、current RMS は表示値または watch 補助に留める。

### Pause replay で止まらない問題

`toggleReplay()` が先に `state.playing` を false にしてから `pauseReplay()` を呼び、`pauseReplay()` 内の条件によって timer clear が実行されない不具合があった。

今後は pause 処理は単一関数に集約し、必ず以下を同時に行う。

```text
clearInterval(timer)
timer = null
playing = false
button label = "Play replay"
```

### Play replay で動かない問題

v3.7 では replay clock を wall-clock ベースに変更した際、必要な replay clock 変数が未定義のままになり、timer callback 実行時に例外で停止した。timer が生成されるだけでは不十分である。

v3.8 では、`run_replay_advancement_checks.js` により以下を検証する。

```text
Play → tick実行 → state.tが進む
Pause → tick実行してもstate.tが進まない
再Play → tick実行 → state.tが再び進む
```

## 実データ接続時の基本方針

v3.8 simulator は real XFFTS raw decoder ではない。実データ接続時は、QuicklookProducer を XFFTS データ取得系に入れない。

```text
XFFTS hardware
  ↓
XFFTS server / recorder  ← データ取得・保存の本体
  ↓ read-only complete records
QuicklookProducer         ← sidecar reader / producer
  ↓ compact quicklook outputs
QuicklookViewer
```

重要な境界は次である。

- XFFTS recorder がデータを取得・保存する。
- QuicklookProducer はデータを取得しない。保存済みまたは追記中の complete record を read-only で読む。
- Producer は前回 cursor 以降だけを読む。
- incomplete tail は処理せず次回に保留する。
- spectra average は毎回全履歴を足し直さず running mean で更新する。

## 開発フェーズへの反映

Phase 1 では UI/semantics simulator を v3.8 で固定し、Phase 2 では synthetic source の代わりに file-based complete-record adapter を接続する。NECST v4 本体への初期改変は、manifest 出力と quicklook metadata のみに限定する。ROS2 node として quicklook を制御 graph に入れるのは初期段階では避ける。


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

# NECST / XFFTS Quicklook 開発マスタープラン v3.2 expanded

## 0. 結論

この文書は `necst_quicklook_development_master_plan_ja_20260614.md` を単純に置き換えるのではなく、**旧 master plan の情報を保持したまま、v2.24 UI検討後の決定事項を上位に追加した完全版**である。

v3.1 は実装者向けに短く整理しすぎており、旧資料にあった検討経緯・MVP分割・対象リポジトリ・acceptanceの細部が見えにくくなっていた。v3.2 では以下を明確にする。

1. 観測者が見る UI として、TP / OBSMODE / raw reference / calibrated spectra / thumbnails / product status / sync status を一貫させる。
2. Quicklook の更新は **observed time** ではなく、**available complete records** に基づく。
3. 分光計PC直接実行と rsync mirror 実行の両方を同じ data-source abstraction で扱う。
4. RMS/TP の速度範囲など、天体・Line依存の quicklook パラメータは `record.toml` に簡潔に追加する。
5. 旧資料の MVP / data contract / offline prototype / acceptance / implementation tickets は削らずに保持する。

## 1. v2.24 UI 検討で固まったこと

### 1.1 画面上の分離

Quicklook UI は、観測者が「いま何が起きているか」をすぐに判断できることを最優先する。

- 未較正系:
  - All-product TP monitor
  - OBSMODE timeline
  - selected product TP vs time
  - Raw reference spectra: HOT / OFF / ON
- 較正済み系:
  - selected product rough calibrated spectrum
  - all-product calibrated spectra thumbnails
  - current spectrum と all completed average の重ね描き
- 状態系:
  - Product status
  - Data sync status
  - Mode / long-view explanation

未較正の Raw reference spectra は TP monitor と同じ側に置く。calibrated spectra は thumbnails と同じ側に置く。

### 1.2 時間軸

TP heatmap と OBSMODE bar は同一の時間軸を共有しなければならない。product label 用の左余白を持つ場合、OBSMODE bar も同じ plot margin を使う。

- 横軸は elapsed time を必ず表示する。
- 1時間超 OTF / Grid では overview と短時間 window を切り替える。
- Last 60 s だけでは短すぎるため、5 / 10 / 15 min も扱う。

### 1.3 spectra 更新単位

TP は dump ごとに更新してよい。一方、spectra は completed unit ごとに更新する。

- PSW / Grid: latest completed 30 s ON block
- OTF: latest completed selected integration window, e.g. 2 / 5 / 10 / 15 / 30 s
- all completed ON average: 上記 current spectra の running mean

逐次平均は次式で行い、全履歴を毎回足し直さない。

```text
count += 1
mean_new = mean_old + (current - mean_old) / count
```

### 1.4 current と all average の関係

current spectrum は雑音が大きく、all completed average は同じ current spectrum 群の平均として雑音が下がって見える必要がある。両者が別々の synthetic generator から作られているように見える UI は不可である。

### 1.5 product status と sync status の分離

rsync 遅延や direct local の read lag は product warn に混ぜない。

- Product status: product の相対的/絶対的異常
- Sync status: data source / mirror / lag / stale / disconnected

## 2. record.toml quicklook section の位置づけ

RMS や TP の速度範囲は観測天体・Line・window に依存する。解析アルゴリズムや出力データそのものの定義ではなく、quicklook/QC 用の表示・判定パラメータである。

そのため、`record.toml` に以下を追加する。

```toml
[quicklook]
enabled = true

[quicklook.defaults]
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
psw_grid_spectrum_update = "completed_on"
status_profile = "relative_by_family"

[[quicklook.groups]]
recording_group = "co115_12CO_J1_0"
windows = ["12CO_J1_0"]
tp_ranges_kms = [[-40.0, 40.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
```

Quicklook section は product catalog / recording window / LO profile の解決後に channel range へ変換する。

## 3. data source modes

### 3.1 Direct local / spectrometer PC

分光計PCで直接 Quicklook を動かす場合でも、最後の incomplete record は読まない。

```text
observed_time = available_data_time
sync_lag = 0
reader = complete-record only
```

分光計PCに負荷をかけないため、全 ch 全 product 全 dump を viewer が保持する設計は禁止する。

### 3.2 rsync mirror / analysis PC

解析PCでは rsync で届いた complete records のみを処理する。

```text
observed_time >= available_data_time
plots/status/spectra = available complete records only
```

sync lag は上部に表示する。lag だけで product warn にしない。

## 4. rsync の推奨方式

最終的な推奨は、分光計PCで軽量 producer を動かし、compact quicklook output を解析PCが pull する方式である。

- 分光計PC:
  - raw追記を監視
  - complete record のみ処理
  - TP chunk / spectra preview / status を軽量出力
- 解析PC:
  - compact output を rsync pull
  - viewer / dashboard を表示

raw append file を直接 rsync する方式は暫定案に留める。NFS は分光計PCへのI/O依存が強くなるため原則非推奨寄りである。

## 5. v3.2 で残す旧資料の意味

旧 master plan 群には、現在の簡潔な仕様だけでは見えない以下の価値がある。

- なぜこの構成になったか。
- どの案を捨てたか。
- MVP をどう段階分けしたか。
- 実装対象がどの repository にまたがるか。
- acceptance の観点。

したがって、旧資料は `90_reference_legacy_20260613_20260615/` に残す。

## 6. v3.2 の更新版フェーズ

### Phase 0: UI review / 仕様固定

v2.24 UI を観測者視点でレビューし、用語・配置・色・status の意味を固定する。

### Phase 1: Offline resolver / producer prototype

実データまたは保存済みバイナリから product catalog / quicklook config / TP / spectra preview / status を生成する。

### Phase 2: Viewer prototype

実ファイルを読む viewer を実装する。simulator でできていた挙動を実データに接続する。

### Phase 3: 分光計PC safe-mode producer

分光計PCで直接動かせるが、CPU/I/O負荷を制限する producer を実装する。

### Phase 4: rsync mirror 実地試験

解析PCで `Direct local` と `rsync mirror` の lag / stale / delayed 表示を比較する。

### Phase 5: 運用統合

観測UI・progress・quicklook・log の連携を整理する。

## 7. 現時点の未決事項

1. 分光計PCで producer を常時動かすか、解析PC側から raw mirror を読む暫定運用を先に試すか。
2. compact output の最終ファイル形式を JSONL/NPZ/SQLite のどこまで広げるか。
3. family coadd を quicklook MVP に入れるか、後段に回すか。
4. status threshold を観測所 TOML と record TOML のどちらで管理するか。
5. Web viewer を static file + small Python service にするか、完全 static に近づけるか。

---

# Appendix A. 旧 master plan 本文保持

以下は `necst_quicklook_development_master_plan_ja_20260614.md` の内容を、削除せずに保持したものである。古い記述は v3.2 の上位方針で読み替える。

# NECST / XFFTS Quicklook 開発マスタープラン v1

作成日: 2026-06-14  
目的: `necst_xffts_quicklook_output_spec_ja_20260614.md` を実装に結びつけるため、検討・文書化・offline prototype・実装・検証の進め方を固定する。  
位置づけ: 次のチャットや別担当者が迷わず開発を開始できるようにするための上位計画書。  
重要方針: **観測系に手を入れる前に、出口仕様・データ契約・試験基準を小さく凍結し、offline prototype で検証する。**

---

## 0. 結論

今すぐ `SpectralData` や観測プログラムを大きく改修するのは避ける。まず、以下の順で進める。

```text
Phase 0: 文書整理と仕様凍結
  0A. User Output Contract v1 を凍結
  0B. MVP Scope v1 を凍結
  0C. Data Contract v1 を凍結
  0D. Acceptance Test Plan v1 を凍結

Phase 1: Offline prototype
  観測プログラム・分光記録プログラムには触らない。
  擬似 sidecar または既存 SDFITS から、期待する quicklook 画面を生成する。

Phase 2: Analysis-side implementation
  Data Contract を読む viewer / report / sync mock を作る。
  解析 PC 側だけで動かす。

Phase 3: Observation metadata extension
  観測シーケンスの progress / plan / events に quicklook 用 metadata を追加する。
  まだ spectrum sidecar producer は入れない。

Phase 4: Spectrometer QuicklookProducer
  分光計 PC 側で latest / cumulative / TP sidecar を non-blocking に出す。
  raw 記録優先、drop 可、無効化可、安全試験必須。

Phase 5: ON RMS and post-run quick analysis
  TP / spectrum / sync が安定してから ON RMS と観測直後 report を追加する。

Phase 6: Raw sync and SDFITS report integration
  観測終了後の raw sync、converter、SDFITS report を統合する。
```

この順序にする理由は、**出口仕様の未確定部分を観測系コードに持ち込まないため**である。特に、XFFTS 取得経路は失敗時の影響が大きいため、offline prototype で画面・schema・計算範囲を確認してから触る。

---

## 1. いま複雑になっている理由

現在の文書群には、以下の内容が混在している。

```text
- ユーザーが見たい出力
- 観測中にやること / やらないこと
- product / family の定義
- TP / RMS の定義
- 分光計 PC の安全設計
- 観測 mode ごとの quicklook
- rsync 自動同期
- post-run report
- 実装ファイル案
- 試験項目
```

それぞれは重要だが、同じ文書内に混在すると、開発者は「最初の実装対象」が分からなくなる。したがって、文書を増やすためではなく、**意思決定の順序を固定するため**に整理する。

ただし、検討プロセス自体を複雑にしすぎてはいけない。最初に凍結する文書は 4 本だけにする。

```text
1. User Output Contract v1
2. MVP Scope v1
3. Data Contract v1
4. Acceptance Test Plan v1
```

この 4 本が固まるまで、観測系コードの改修に入らない。

---

## 2. 既存 md ファイルの扱い

### 2.1 上位仕様として使う文書

| 役割 | ファイル | 扱い |
|---|---|---|
| 出口仕様の基準 | `necst_xffts_quicklook_output_spec_ja_20260614.md` | **最重要。User Output Contract v1 のベース** |
| 安全性・全体構成 | `necst_xffts_quicklook_realistic_implementation_plan_ja_20260613.md` | **アーキテクチャと安全設計のベース** |
| 初期設計思想 | `xffts_quicklook_qc_design_guideline_ja_20260612.md` | 背景・同期・sidecar 方針の参照 |
| mode-specific 案 | `necst_observation_quicklook_mode_spec_ja_20260613.md` | 参考。ただし MVP では map / fit を削る |

### 2.2 参考文書に降格する文書

以下は詳細すぎるため、いったん実装の直接基準にはしない。必要な部分を新しい 4 文書に移す。

```text
necst_quicklook_observation_program_modification_spec_ja_20260614.md
necst_quicklook_analysis_program_modification_spec_ja_20260614.md
```

これらは「最終的にどう改修し得るか」のメモとして有用だが、今の段階では粒度が細かく、MVP との境界が曖昧である。実装前に、User Output Contract / Data Contract / Acceptance Test Plan に基づいて再編集する。

### 2.3 UI イメージ画像

以下は UI の方向性確認用に使う。実装仕様としては扱わない。

```text
観測中_quicklook_ダッシュボード.png
pswクイックルックダッシュボード.png
otf観測進行ダッシュボード.png
科学的な観測インターフェースデザイン.png
```

特に、以前の図では RMS が全状態で出るように見える部分があったが、最新方針では、**TP は全 OBSMODE、RMS は ON 点のみ**である。

---

## 3. 対象コードの特定

### 3.1 観測シーケンス側 `necst`

使用 zip:

```text
necst--474-feat-progress-timesync-display-derivations-2(2).zip
```

主に確認・改修対象となるコード:

```text
necst/procedures/observations/observation_base.py
necst/procedures/observations/progress.py
necst/procedures/observations/file_based.py
necst/procedures/observations/position_switching.py
necst/procedures/observations/rsky.py
necst/procedures/observations/skydip.py
necst/procedures/observations/spectral_recording_sequence.py
necst/rx/spectrometer.py
```

役割:

```text
observation_base.py / file_based.py:
  record_name, lifecycle, record start/stop, progress 出力の中心。

progress.py:
  observation_plan.json, observation_events.jsonl, observation_progress.json の出力を確認する。

position_switching.py / rsky.py / skydip.py:
  mode-specific metadata の候補を確認する。

spectral_recording_sequence.py:
  spectral recording setup と stream/product 生成の関係を確認する。

necst/rx/spectrometer.py:
  SpectralData.fetch_data(), get_data(), record(), stream(), spectrometer_status が quicklook producer の候補地点。
```

重要注意:

```text
MVP の Phase 1〜2 では、このコードには触らない。
Phase 3 で progress metadata のみ追加。
Phase 4 で初めて SpectralData に QuicklookProducer hook を入れる。
```

### 3.2 XFFTS driver / recorder 側 `neclib`

使用 zip:

```text
neclib--786-feat-xffts-hardening-nonblocking-iers-preload(2).zip
```

主に確認・改修対象となるコード:

```text
neclib/devices/spectrometer/xffts.py
neclib/recorders/recorder.py
neclib/recorders/necstdb_writer.py
neclib/coordinates/observations/grid.py
neclib/coordinates/observations/otf.py
neclib/coordinates/observations/psw.py
neclib/coordinates/observations/radio_pointing.py
```

役割:

```text
xffts.py:
  driver 側 data_queue と drop warning の安全性確認。

recorder.py:
  Recorder.append() が writer 群へ同期的に渡す構造を確認。
  QuicklookProducer を Recorder writer として雑に足すのは避ける。

necstdb_writer.py:
  raw 記録の background writer。原則ここを quicklook 用に大きく改造しない。

coordinates/observations/*.py:
  Grid/OTF/PSW/Radio pointing の item/geometry 定義確認。
```

### 3.3 ROS message 側 `necst-msgs`

使用 zip:

```text
necst-msgs-main-2.zip
```

関連ファイル:

```text
msg/Spectral.msg
msg/SpectrometerStatus.msg
msg/ControlStatus.msg
msg/RecordMsg.msg
msg/ScanBlockSection.msg
srv/ApplySpectralRecordingSetup.srv
srv/SetSpectralRecordingGate.srv
```

MVP 方針:

```text
初期実装では ROS msg を変更しない。
既存 msg で不足する情報は sidecar JSON/NPZ に出す。
ROS msg 変更は互換性リスクが大きいため、Phase 5 以降の必要性判断に回す。
```

### 3.4 raw DB 側 `necstdb`

使用 zip:

```text
necstdb-master(11).zip
```

関連ファイル:

```text
necstdb/necstdb.py
necstdb/recover.py
necstdb/utils/data_utils.py
necstdb/utils/struct_utils.py
```

MVP 方針:

```text
初期実装では necstdb 本体を変更しない。
offline prototype で raw reader が必要になった場合のみ、既存 API で読む。
```

### 3.5 XFFTS UDP library `xfftspy`

使用 zip:

```text
xfftspy--10-release_v020.zip
```

関連ファイル:

```text
xfftspy/data_consumer.py
xfftspy/udp_client.py
xfftspy/util.py
```

MVP 方針:

```text
初期実装では変更しない。
XFFTS 取得性能の前提確認と負荷試験で参照する。
```

### 3.6 解析パッケージ / converter 側

使用 zip:

```text
アーカイブ(14).zip
```

関連ファイル:

```text
src/tools/necst/necst_v4_sdfits_converter.py
src/tools/necst/spectral_recording_snapshot.py
src/sd_radio_spectral_fits/fitsio.py
src/sd_radio_spectral_fits/calibrate.py
src/sd_radio_spectral_fits/coadd.py
src/sd_radio_spectral_fits/baseline.py
src/sd_radio_spectral_fits/regrid_vlsrk.py
src/sd_radio_spectral_fits/profile_view/viewer.py
src/sd_radio_spectral_fits/profile_view/grid.py
src/sd_radio_spectral_fits/profile_view/montage.py
src/sd_radio_spectral_fits/map_3d/*.py
plot_sdfits_channel_mean_by_obsmode.py
```

MVP 方針:

```text
Phase 1 の offline prototype は、まず解析パッケージ側または独立 tools として作る。
観測系に触らず、SDFITS または synthetic data から quicklook sidecar 相当を作る。
converter は観測中には使わず、観測後 Stage B で一度だけ使う。
```

---

## 4. 仕様として凍結する最小出力

User Output Contract v1 では、以下だけを必須にする。

### 4.1 観測中必須出力

```text
1. selected product/family latest spectrum
2. selected product/family cumulative spectrum
3. product × time TP monitor
4. OBSMODE bar on TP monitor
5. product status table
6. product thumbnail spectra
7. mode-specific progress text
```

### 4.2 ON RMS の扱い

ON RMS は重要だが、実装順は後でもよい。

```text
MVP v1:
  RMS 欄は UI/schema に用意する。
  計算できない場合は N/A と表示する。

MVP v1.5:
  ON/OFF/HOT item spectrum が揃った時点で rough ON RMS を解析 PC 側で計算する。
```

理由:

```text
TP は分光計 output の単純な window mean なので producer 側で安全に計算できる。
RMS は rough chopper-wheel の文脈が必要であり、ON 点のみ有効。
このため、RMS を分光計 PC 側の MVP に入れると複雑化しやすい。
```

### 4.3 観測中にやらないもの

```text
- 天体強度 map
- Grid map
- OTF gridded map
- formal calibrated spectrum
- baseline fitting
- formal skydip tau
- formal radio pointing fit
- cube / map 作成
```

Radio pointing だけは例外として、観測中に `offset vs total intensity` は出してよい。ただし Gaussian fit は optional / provisional とする。

---

## 5. User Output Contract v1 の作成方針

既存 `necst_xffts_quicklook_output_spec_ja_20260614.md` をベースに、以下のように短縮・凍結する。

### 5.1 残す内容

```text
- product は IF ではなく表示・QC の最小単位
- family は coadd 可能な product 群。ただし coadd は設定明示時のみ
- latest spectrum と cumulative spectrum
- TP は全 OBSMODE で有効
- RMS は ON 点のみ有効
- TP/RMS/line channel range は設定可能
- 観測中 map は不要
- Radio pointing は offset-intensity を出してよい
```

### 5.2 削る、または後段に移す内容

```text
- family coadd の詳細 UI
- mode-specific post-run report の詳細
- sync command の詳細
- sidecar file layout の詳細
- 実装対象コードの詳細
```

これらは Data Contract / Sync Spec / Postrun Report Spec へ移す。

---

## 6. MVP Scope v1

### 6.1 MVP v1 の実装対象

```text
A. Offline prototype
  - synthetic product data または既存 SDFITS から sample sidecar を作る
  - latest spectrum / cumulative spectrum / TP monitor を描く
  - product status table を出す
  - OBSMODE bar を出す

B. Data Contract
  - product_catalog.json
  - latest/product_latest.npz
  - latest/product_cumulative.npz
  - latest/product_status.json
  - timeseries/tp_*.jsonl
  - flags/done.flag

C. Analysis viewer
  - latest_dashboard.png
  - product_status.csv
  - tp_monitor.png
  - summary.md
```

### 6.2 MVP v1 から外すもの

```text
- live SpectralData hook
- live rsync systemd service
- ON RMS 実計算
- family coadd の自動処理
- Grid/OTF map
- skydip tau
- pointing Gaussian fit
- raw sync / converter integration
```

### 6.3 MVP v1.5

```text
- ON RMS を解析 PC 側で追加
- family coadd 表示を追加
- radio pointing offset-intensity を追加
```

### 6.4 MVP v2

```text
- 観測 metadata extension
- sync daemon
- Spectrometer QuicklookProducer
```

---

## 7. Data Contract v1

### 7.1 ディレクトリ構造

```text
qlook_session/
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
```

MVP では `qlook_session/` を offline prototype の出力 directory とする。live 実装時は、これを `/data/xffts_quicklook/sessions/<record_name>/` に対応させる。

### 7.2 `product_catalog.json`

必須項目:

```json
{
  "schema_version": "necst_qlook_product_catalog_v1",
  "record_name": "sample_otf_orion",
  "nchan_default": 4096,
  "channel_axis": "native_channel",
  "windows": {
    "total_power": [0, 4096],
    "rms": [[200, 800], [3200, 3800]],
    "line": [1800, 2200]
  },
  "products": [
    {
      "product_id": "1LU_IF01_SPW0",
      "stream": "1LU",
      "if_id": "IF01",
      "spw_id": "SPW0",
      "family_id": "family_12CO",
      "coadd_group_id": "12CO_main",
      "coadd_allowed": true,
      "nchan": 4096
    }
  ]
}
```

設計判断:

```text
- product_id は一意。
- 1 IF が複数 SPW に分かれる場合は product を分ける。
- family/coadd は自動推測しない。
- channel range は native channel で指定する。
```

### 7.3 `latest/product_latest.npz`

必須 array:

```text
product_id[str, n_product]
time_start_unix[float64, n_product]
time_stop_unix[float64, n_product]
obsmode[str, n_product]
n_dump[int32, n_product]
spectrum_mean[float32, n_product, nchan]
tp[float32, n_product]
finite_fraction[float32, n_product]
zero_fraction[float32, n_product]
```

### 7.4 `latest/product_cumulative.npz`

必須 array:

```text
product_id[str, n_product]
time_start_unix[float64, n_product]
time_stop_unix[float64, n_product]
n_dump_total[int64, n_product]
spectrum_mean[float32, n_product, nchan]
tp_cumulative[float32, n_product]
```

### 7.5 `latest/product_status.json`

必須項目:

```json
{
  "schema_version": "necst_qlook_product_status_v1",
  "updated_unix": 1774104731.5,
  "products": [
    {
      "product_id": "1LU_IF01_SPW0",
      "latest_age_sec": 1.2,
      "tp_latest": 0.421,
      "tp_ratio": 1.01,
      "rms_latest_on": null,
      "rms_state": "N_A",
      "n_dump_total": 12345,
      "status": "OK",
      "reason": ""
    }
  ]
}
```

### 7.6 `timeseries/tp_*.jsonl`

1 行 1 product 1 time bin:

```json
{"time_unix":1774104731.5,"product_id":"1LU_IF01_SPW0","obsmode":"ON","tp":0.421,"n_dump":5,"metadata_id":"ON003"}
```

MVP では immutable chunk とする。

---

## 8. Offline prototype 計画

### 8.1 目的

```text
- 出口仕様が本当に観測者に有用か確認する
- product / family / TP / RMS 欄の UI を確認する
- Data Contract が開発可能か確認する
- 観測系コードに触らず失敗できる場所を作る
```

### 8.2 入力候補

優先順位:

```text
1. synthetic data
   最初はこれが最良。product 数、OBSMODE、異常 product を自由に作れる。

2. 既存 SDFITS
   fitsio.read_scantable で読めるデータから sample sidecar を作る。

3. 既存 raw / NECSTDB
   後段。最初から raw reader に依存しない。
```

### 8.3 生成するコマンド案

```bash
necst-qlook-simulate-sidecar \
  --mode otf \
  --n-product 16 \
  --nchan 4096 \
  --duration-sec 1200 \
  --out qlook_session_sample

necst-qlook-render-dashboard \
  qlook_session_sample \
  --out qlook_dashboard_sample
```

または Python module として:

```python
from necst_qlook.prototype import simulate_sidecar, render_dashboard

simulate_sidecar(...)
render_dashboard(...)
```

### 8.4 出力

```text
qlook_dashboard_sample/
  dashboard.png
  dashboard.html        # optional
  product_status.csv
  tp_monitor.png
  spectra_overview.png
  summary.md
```

### 8.5 合格条件

```text
- product latest spectrum が表示される
- product cumulative spectrum が表示される
- TP monitor に HOT/OFF/ON/SKY/OTHER bar が重なる
- TP は ON 以外でも表示される
- RMS は ON 以外では N/A と表示される
- 異常 product が status table で分かる
- 16 product でも画面が破綻しない
- 1 IF 複数 product の catalog を扱える
```

---

## 9. Analysis-side implementation 計画

### 9.1 最初に作る module / tools

観測系から独立して、まず解析側に置く。

候補パッケージ名:

```text
necst_qlook
```

または既存解析パッケージ内に置く場合:

```text
sd_radio_spectral_fits.quicklook
```

最初は独立 `tools/necst_qlook/` として始めるのがよい。既存解析パッケージに入れるかは、prototype 後に判断する。

想定ファイル:

```text
necst_qlook/
  __init__.py
  schema.py
  simulate.py
  reader.py
  metrics.py
  render.py
  cli.py
```

CLI:

```text
necst-qlook-simulate-sidecar
necst-qlook-render-dashboard
necst-qlook-validate-session
```

### 9.2 `schema.py`

担当:

```text
- product_catalog.json の読み書き
- product_latest.npz の読み書き
- product_cumulative.npz の読み書き
- product_status.json の読み書き
- tp_*.jsonl の読み書き
- schema version check
```

### 9.3 `metrics.py`

担当:

```text
- TP 計算
- TP ratio
- finite_fraction / zero_fraction
- status 判定
- ON RMS は v1.5 で追加
```

### 9.4 `render.py`

担当:

```text
- selected product latest spectrum
- selected product cumulative spectrum
- TP heatmap
- OBSMODE bar
- product status table
- thumbnail spectra
```

matplotlib で十分。最初から web UI にしない。

---

## 10. Sync / deployment は prototype の後

同期仕様は重要だが、実装順序としては offline prototype の後でよい。

### 10.1 最終方針

```text
解析 PC から pull
raw は観測中に同期しない
quicklook root だけ自動同期
latest は上書き同期
timeseries は immutable chunk として追加同期
.tmp は読まない
```

### 10.2 MVP sync command

```bash
# latest: 上書き同期
rsync -a --delete \
  xffts:/data/xffts_quicklook/sessions/<record_name>/latest/ \
  /analysis/xffts_quicklook/sessions/<record_name>/latest/

# timeseries: 完成済み chunk のみ追加同期
rsync -a --ignore-existing \
  --exclude='*.tmp' \
  xffts:/data/xffts_quicklook/sessions/<record_name>/timeseries/ \
  /analysis/xffts_quicklook/sessions/<record_name>/timeseries/

# status/current: 上書き
rsync -a \
  xffts:/data/xffts_quicklook/current_session.json \
  xffts:/data/xffts_quicklook/latest_status.json \
  /analysis/xffts_quicklook/
```

### 10.3 systemd service は後段

systemd daemon は Phase 2.5 以降でよい。最初は手動 `rsync` と local directory で動かす。

---

## 11. Observation metadata extension 計画

### 11.1 目的

解析 PC が mode-specific な意味を復元できるように、観測シーケンスが最低限の metadata を出す。

### 11.2 追加候補

`observation_plan.json` / `observation_events.jsonl` / `observation_progress.json` に以下を追加する。

```text
quicklook:
  profile
  product_catalog_path or recording_setup_reference
  windows
  current_item_id
  current_calibration_group_id
  mode_specific
```

mode-specific:

```text
PSW:
  ON point id
  OFF/HOT id
  calibration_group_id

Grid:
  grid point id
  grid index
  offset
  calibration_group_id

OTF:
  line_index
  scan_block_id
  scan direction

Skydip:
  step id
  elevation
  airmass

Radio pointing:
  offset point id
  delta_az
  delta_el
  scan_axis
```

### 11.3 注意

```text
metadata_id には詳細を詰め込まない。
metadata_id は短い join key として使う。
詳細は plan/events 側に置く。
```

---

## 12. Spectrometer QuicklookProducer 計画

### 12.1 実装時期

Phase 4 で初めて実装する。Phase 0〜3 では実装しない。

### 12.2 実装箇所

主候補:

```text
necst/rx/spectrometer.py
  SpectralData.record()
```

ただし `record()` 内で行うことは、以下だけに限定する。

```text
quicklook_producer.submit_nowait(packet)
```

禁止:

```text
- record() 内 np.savez
- record() 内 JSON 書き込み
- record() 内 calibration
- queue.put(block=True)
- 1 dump 1 file
```

### 12.3 Producer worker

新規 module 候補:

```text
necst/rx/quicklook.py
```

または:

```text
necst/rx/spectrometer_quicklook.py
```

責務:

```text
- packet を bounded queue で受ける
- product ごとに latest accumulator 更新
- product ごとに cumulative accumulator 更新
- TP timeseries を chunk 出力
- product_status.json 更新
- .tmp → os.replace
- drop count / write error を status に出す
```

### 12.4 安全条件

```text
quicklook_enabled = false で完全無効化可能
queue maxsize は小さくする
queue full なら drop
worker exception は握りつぶさず status に記録、raw は継続
output disk full なら quicklook を停止、raw は継続
```

---

## 13. Acceptance Test Plan v1

### 13.1 Offline prototype acceptance

```text
[合格]
- synthetic 16 product session を生成できる
- product_latest.npz / product_cumulative.npz / tp_*.jsonl を validate できる
- dashboard.png を生成できる
- TP monitor に HOT/OFF/ON/SKY/OTHER が出る
- RMS は未計算時 N/A と出る
- bad product が status table に出る
```

### 13.2 Data contract acceptance

```text
[合格]
- product_id が一意である
- 1 IF 複数 SPW の product_catalog を扱える
- latest は上書き可能な構造である
- timeseries は append-only chunk として扱える
- .tmp を無視できる
- version mismatch を検出できる
```

### 13.3 Analysis viewer acceptance

```text
[合格]
- qlook_session directory だけから表示できる
- raw / converter に依存しない
- product 数 4, 16, 32 で描画できる
- channel 数 4096, 32768 で描画できる
- 表示が 5 秒以内に終わる
```

### 13.4 Observation metadata acceptance

```text
[合格]
- PSW/Grid/OTF/RSky/Skydip/Radio pointing で current item が追える
- metadata_id と plan/events の join ができる
- done/abort/error が判定できる
```

### 13.5 Spectrometer producer acceptance

```text
[合格]
- quicklook OFF/ON で XFFTS drop が増えない
- queue full で quicklook drop し raw は継続
- worker kill で raw は継続
- output disk full で raw は継続
- NECSTDB writer queue が増え続けない
- latest_age / drop_count が status に出る
```

---

## 14. 実装チケット案

### Ticket 0: 文書凍結

```text
T0-1 User Output Contract v1 作成
T0-2 MVP Scope v1 作成
T0-3 Data Contract v1 作成
T0-4 Acceptance Test Plan v1 作成
```

### Ticket 1: Offline prototype

```text
T1-1 necst-qlook-simulate-sidecar
T1-2 necst-qlook-validate-session
T1-3 necst-qlook-render-dashboard
T1-4 synthetic 異常ケース集
```

### Ticket 2: Viewer / report

```text
T2-1 product latest/cumulative spectrum plot
T2-2 TP heatmap + OBSMODE bar
T2-3 product status table
T2-4 summary.md / product_status.csv 出力
```

### Ticket 3: Sync mock

```text
T3-1 local mirror sync mock
T3-2 rsync-once script
T3-3 rsync-loop script
```

### Ticket 4: Observation metadata

```text
T4-1 progress quicklook section
T4-2 PSW metadata
T4-3 Grid metadata
T4-4 OTF metadata
T4-5 Skydip metadata
T4-6 Radio pointing metadata
```

### Ticket 5: Spectrometer producer

```text
T5-1 QuicklookProducer skeleton
T5-2 product latest/cumulative accumulator
T5-3 TP timeseries writer
T5-4 product_status writer
T5-5 failure / drop status
T5-6 load test
```

### Ticket 6: ON RMS / post-run

```text
T6-1 ON/OFF/HOT item join
T6-2 rough ON RMS calculator
T6-3 sidecar quick report
T6-4 SDFITS report connector
```

---

## 15. 未決事項リスト

これらは今の md 群に十分明確には入っていない、または実装前に決める必要がある。

### 15.1 product_catalog の生成元

候補:

```text
A. spectral recording setup から自動生成
B. spectrometer config から生成
C. analysis config から生成
D. 最初は手書き JSON
```

推奨:

```text
MVP v1: 手書きまたは synthetic generator
MVP v2: spectral recording setup / snapshot から生成
```

### 15.2 cumulative spectrum の範囲

候補:

```text
A. 観測開始から現在まで
B. current item 内
C. OBSMODE ごと
D. product/family ごと
```

推奨 MVP:

```text
観測開始から現在までの product cumulative
ただし OBSMODE は混ざるため、表示には current OBSMODE を明示する。
ON-only cumulative は v1.5 以降。
```

注意:

```text
HOT/OFF/ON が混ざる cumulative spectrum は科学的 spectrum ではない。
観測中の取得状態確認用と明記する。
```

### 15.3 TP 正規化

候補:

```text
raw TP
TP / rolling median
TP - rolling median
z-score
```

推奨 MVP:

```text
raw TP と TP/median の切替を viewer 側で実装。
producer は raw TP のみ保存。
```

### 15.4 RMS 計算場所

候補:

```text
A. 分光計 PC
B. 解析 PC
```

推奨:

```text
解析 PC。
理由: ON/OFF/HOT 対応、rough chopper-wheel、line-free windows の文脈が必要であり、分光計 PC に入れると責務が増える。
```

### 15.5 family coadd

推奨:

```text
MVP v1: product 表示のみ
MVP v1.5: family 表示。ただし coadd_allowed=true の product のみ
```

### 15.6 ROS msg 変更

推奨:

```text
MVP では変更しない。
sidecar file で表現する。
必要性が明確になった時点で necst-msgs を検討する。
```

---

## 16. 検討プロセスが複雑すぎないかの再評価

この計画では文書が増えて見えるが、実際に最初に必要なのは 4 文書だけである。

```text
必須文書:
  1. User Output Contract v1
  2. MVP Scope v1
  3. Data Contract v1
  4. Acceptance Test Plan v1
```

それ以外は、実装が進んでから必要になったタイミングで作る。

作らない方がよい文書:

```text
- mode ごとの詳細 report 仕様を最初から全て書いた文書
- web UI の詳細仕様
- ROS msg 改修仕様
- full SDFITS report 仕様
- formal calibration 仕様
```

これらは MVP 完了後でよい。

**重要なのは、offline prototype を先に作ることで、文書だけで議論し続けないことである。**

---

## 17. 次の具体的作業

### Step 1

既存 `necst_xffts_quicklook_output_spec_ja_20260614.md` を短縮して、次を作る。

```text
quicklook_user_output_contract_v1.md
```

### Step 2

本書の Section 6 を切り出して、次を作る。

```text
quicklook_mvp_scope_v1.md
```

### Step 3

本書の Section 7 を切り出して、次を作る。

```text
quicklook_data_contract_v1.md
```

### Step 4

本書の Section 13 を切り出して、次を作る。

```text
quicklook_test_acceptance_plan_v1.md
```

### Step 5

offline prototype を実装する。

```text
necst-qlook-simulate-sidecar
necst-qlook-render-dashboard
necst-qlook-validate-session
```

### Step 6

prototype の dashboard を実際に見て、次を判断する。

```text
- product latest/cumulative は役に立つか
- TP heatmap は見やすいか
- RMS 欄は N/A でも許容できるか
- 16 product / 32 product で破綻しないか
- family 表示を MVP v1 に入れるか v1.5 に回すか
```

この判断後に、初めて観測プログラム側の改修計画へ進む。

---

## 18. 最終判断

現段階では、仕様書をさらに大きくするのではなく、**実装に必要な契約を小さく固定し、offline prototype で検証する**のが最も安全である。

最初の開発対象は、観測プログラムではなく、解析 PC 側で動く offline prototype とする。

これにより、次を避けられる。

```text
- XFFTS 取得経路を早期に壊す
- UI が未確定なまま producer を実装する
- product/family schema が曖昧なまま sidecar を出す
- RMS/calibration/map まで一気に入れて複雑化する
```

一方で、最終的には分光計 PC 側に generic QuicklookProducer を入れる方針は維持する。なぜなら、raw を観測中に同期・tail する設計よりも、product latest / cumulative / TP sidecar を出す方が、運用も解析も単純になるためである。

したがって、本計画に従う場合の開発の第一歩は次である。

```text
1. User Output Contract v1
2. MVP Scope v1
3. Data Contract v1
4. Acceptance Test Plan v1
5. Offline prototype
```

この 5 つが通れば、その後の観測プログラム・解析プログラム改修はかなり安全に進められる。


# v3.3追加: 実装基準としての統合結論

## A. 実装で優先する順序

1. ProductCatalogResolver を実装し、NANTEN2例で product = stream × window が再現できること。
2. record.toml quicklook section を resolved config に変換すること。
3. Offline Accumulator で complete record only / running mean / TP cache を実装すること。
4. Viewerをv2.24 UIに接続し、Direct local / rsync mirrorを切替できること。
5. 分光計PC safe producer と compact rsync を最後に実機試験すること。

## B. 旧資料から削らずに統合した項目

旧 master plan の対象コード、MVP scope、data contract、offline prototype、analysis-side implementation、sync/deployment、observation metadata extension、Spectrometer QuicklookProducer、acceptance、ticket、未決事項は、この文書と `02`〜`08` に再配置した。

## C. 今後のレビューで見るべき観点

- 観測者が「データが遅れている」のか「productが悪い」のかを区別できるか。
- OTF/Grid長時間観測で、時間軸とintegration windowが直感的か。
- record.tomlのQuicklook設定が短く、天体・lineごとに変えやすいか。
- 分光計PC上のproducerが取得処理に影響しないか。


## v3.3 explicit plot margin rule

`TP_TIME_MARGIN` は TP heatmap, OBSMODE timeline, selected TP が共有する plot-area margin である。product label 用の左余白と右paddingを全canvasで一致させ、HOT/OFF/ONの時刻位置ずれを禁止する。


## v3.4 追加統合: radio pointing, repeat count, skydipping

v3.3まではPSW/Grid/OTFとDirect local/rsync mirrorを中心に仕様化していたが、実観測では radio pointing、repeat count、skydipping が同じUI設計に入る必要がある。v3.4では以下を正式な開発対象に追加する。

- radio pointing は `scan` subtype と `point` subtype に分ける。
  - `scan`: OTFと同じ completed integration window で current spectrum を更新。
  - `point`: PSW/Gridと同じ completed ON point で current spectrum を更新。
  - 専用panelとして offset-intensity と pointing fit result を表示する。
- 観測指示書の `repeat = n` は、`current_repeat` と `all_repeats` の2つの蓄積scopeを持つ。
  - 初期推奨は `both`。Producerは両方のrunning meanを保持し、Viewerで切替える。
  - TP monitorにはrepeat boundaryを表示する。
- Skydippingはスペクトル線quicklookではなく大気quicklookである。
  - 主表示は `airmass` vs `T_sky rough` または `normalized TP`。
  - tau rough / fit residual / fit status を表示する。
  - 点数不足は `waiting/watch` とし、product warnには混ぜない。

詳細仕様は `09_quicklook_mode_extensions_radiopointing_repeat_skydip_ja_20260616_v3_4.md` を基準とする。


---

# v3.8 implementation notes appended for traceability



# v3.8 統合更新（2026-06-17）: 実装済み simulator を基準にした開発方針

## 位置づけ

本節は、v3.3/v3.5 までの設計文書を置き換える短い追記ではない。v3.8 simulator で実際に確認した UI 挙動、失敗した実装、修正した実装、今後の実データ接続で守るべき境界条件を、今後の開発基準として統合するための節である。

v3.8 は、以下の観点では現時点の Quicklook Simulator の基準版である。

- OTF / Grid / PSW / RadioPointing / Skydip の mode semantics を一つの UI で確認できる。
- RadioPointing は scan 型と point 型を分けている。
- repeat count に対して current repeat / all repeats / both の考え方を導入している。
- Skydip は `.obs` 観測指示書を用いない runtime command として扱う。
- Direct local と rsync mirror の data source mode を UI 上で切り替えられる。
- observed time と available data time を分け、sync lag を Product status へ混ぜない。
- replay について、Play で時刻が進む、Pause で止まる、再度 Play で進むことを timer callback 実行まで含めて検証している。

## v3.8 までに実際に起きた UI 後退と再発防止

今回の simulator 開発では、単に機能が足りないだけではなく、次のような後退が実際に発生した。これらは今後の acceptance に残し、実装時の「見た目確認済み」や「timer が作られた」だけで合格にしてはならない。

### TP monitor と OBSMODE bar の横軸不一致

TP heatmap は product label 用の左余白を持つが、OBSMODE bar が異なる左余白で描画されたため、HOT/OFF/ON の位置が TP monitor とずれて見えた。これは完全な不具合であり、Quicklook として許容できない。

今後は、時間軸を共有する描画要素は必ず共通の plot margin を使う。

```text
TP_TIME_MARGIN = { left: product_label_width, right: right_padding }
```

この margin は以下に共通適用する。

- All-product TP monitor
- OBSMODE timeline
- Selected product TP versus time
- sync/data availability overlay
- repeat boundary overlay

### thumbnail の黄色枠と warning の混同

一部 product が黄色枠で囲われ、warning に見えたが、Product status 上の warn と一致していなかった。原因は、古い `product.warn` metadata を thumbnail border に使っていたことである。

今後の原則は以下とする。

- thumbnail border は選択 product のみを示す。
- warning / watch / unknown は Product status table と必要なら小さな status badge に限定する。
- 同じ意味の色を複数の独立ロジックで使わない。

### Product status が全行 warn になる問題

current spectrum の RMS を現実的に悪くした後も、固定しきい値で warn 判定していたため、すべての product が warn になり得た。これは operator に情報を与えない。

今後は、短時間 current RMS だけで warn を立てない。主判定は all completed average RMS と family 内相対評価を基本とし、current RMS は表示値または watch 補助に留める。

### Pause replay で止まらない問題

`toggleReplay()` が先に `state.playing` を false にしてから `pauseReplay()` を呼び、`pauseReplay()` 内の条件によって timer clear が実行されない不具合があった。

今後は pause 処理は単一関数に集約し、必ず以下を同時に行う。

```text
clearInterval(timer)
timer = null
playing = false
button label = "Play replay"
```

### Play replay で動かない問題

v3.7 では replay clock を wall-clock ベースに変更した際、必要な replay clock 変数が未定義のままになり、timer callback 実行時に例外で停止した。timer が生成されるだけでは不十分である。

v3.8 では、`run_replay_advancement_checks.js` により以下を検証する。

```text
Play → tick実行 → state.tが進む
Pause → tick実行してもstate.tが進まない
再Play → tick実行 → state.tが再び進む
```

## 実データ接続時の基本方針

v3.8 simulator は real XFFTS raw decoder ではない。実データ接続時は、QuicklookProducer を XFFTS データ取得系に入れない。

```text
XFFTS hardware
  ↓
XFFTS server / recorder  ← データ取得・保存の本体
  ↓ read-only complete records
QuicklookProducer         ← sidecar reader / producer
  ↓ compact quicklook outputs
QuicklookViewer
```

重要な境界は次である。

- XFFTS recorder がデータを取得・保存する。
- QuicklookProducer はデータを取得しない。保存済みまたは追記中の complete record を read-only で読む。
- Producer は前回 cursor 以降だけを読む。
- incomplete tail は処理せず次回に保留する。
- spectra average は毎回全履歴を足し直さず running mean で更新する。

## 開発フェーズへの反映

Phase 1 では UI/semantics simulator を v3.8 で固定し、Phase 2 では synthetic source の代わりに file-based complete-record adapter を接続する。NECST v4 本体への初期改変は、manifest 出力と quicklook metadata のみに限定する。ROS2 node として quicklook を制御 graph に入れるのは初期段階では避ける。
