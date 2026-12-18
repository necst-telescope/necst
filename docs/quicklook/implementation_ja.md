# Spectral Quicklook 本実装（Phase 1〜5）

観測中のスペクトルを確認するための Quicklook の本実装について説明する。設計の基準は同じディレクトリの v3.12 設計書であり、この文書では実装した内容、使い方、設計書から変えた点を説明する。

## 構成

```text
分光計PC                                        解析PC
┌──────────────────────────────┐               ┌───────────────────────────────┐
│ XFFTS → SpectralData（既存）   │               │ quicklook-mirror               │
│   ↓ NECSTDB 記録（既存）        │  rsync pull   │   mirror_status.json を作る     │
│ <record>/*.data, *.header      │ ────────────▶ │   ↓                            │
│   ↓ 読むだけ                    │               │ quicklook-viewer（HTTP + UI）   │
│ quicklook-producer            │               │   ↓ ブラウザ                    │
│   → <quicklook_root>/...       │               └───────────────────────────────┘
└──────────────────────────────┘
```

- 取得と記録の経路（`necst/rx/spectrometer.py`、`neclib` の recorder）には手を入れていない。Producer が落ちても、遅れても、観測データの記録には影響しない。
- 分光計PC上で直接見る場合（Direct local）は、mirror を使わずに `quicklook-viewer --root <quicklook_root>` で表示する。

## コード

| パス | 役割 |
|---|---|
| `necst/quicklook/necstdb_tail.py` | NECSTDB テーブルの差分読み。完全なレコードだけを読む（`size // record_size`）。ファイルの縮小や inode の変化を検出したら先頭から読み直す。 |
| `necst/quicklook/catalog.py` | `spectral_recording_snapshot.toml` から product catalog を作る。product は stream（入力 × recording window）単位。速度軸は LO chain と frequency axis から計算し、LSRK 補正値があれば適用する。snapshot がないテーブルは channel 軸の product として扱う。 |
| `necst/quicklook/config.py` | `[quicklook]` セクションを product ごとの TP/RMS channel 範囲に解決する。 |
| `necst/quicklook/accumulator.py` | TP の時系列、spectrum unit の切り出し、粗い chopper-wheel 較正、逐次平均、RMS。 |
| `necst/quicklook/status.py` | product status の判定（family 内の相対 RMS）。 |
| `necst/quicklook/contract.py` | データ契約（ディレクトリ構成と atomic write）。 |
| `necst/quicklook/producer.py` | 上記をまとめて記録ディレクトリを追従するプロセス。 |
| `necst/quicklook/mirror.py` | rsync pull と同期状態の判定。 |
| `necst/quicklook/viewer.py`, `necst/quicklook/web/` | HTTP サーバ（`/api/*`）と Web UI。 |
| `necst/quicklook/synthetic.py` | テスト・デモ用の合成記録（実機と同じ列構成の NECSTDB テーブル）。 |
| `necst/quicklook/cli.py`, `bin/quicklook*` | コマンド。 |

`necst/quicklook` は標準ライブラリと NumPy だけに依存する。ROS のない解析PCでも `bin/quicklook-*` を直接実行すれば動く（`import necst` に失敗したときはサブパッケージを直接読み込む）。

## 使い方

### 分光計PC: Producer

```bash
necst quicklook producer --record-root "$NECST_RECORD_ROOT" --output-root ~/quicklook
```

- `--record-root` の下で最新の記録を追従する。`--progress-root`（既定は `$NECST_PROGRESS_ROOT`）に `current_observation_record.txt` があれば、そこに書かれた記録を優先する。新しい記録が現れたら前のセッションを閉じて切り替える。前の記録の正常終了が確認できない場合は `abort.flag` とし、観測完了とは扱わない。
- 特定の記録だけを処理する場合は `--record-dir <dir>` を使う。書き込みが終了した記録を処理する場合は `--once` を付ける（オフライン処理）。オフライン処理で、未処理レコードや不完全な末尾、出力エラーが残った場合は非ゼロで終了する。
- 追従中は、記録に対応する progress の `lifecycle.state = finished`、入力の読み切り、最終出力の成功を確認してから完了を表示する。休止中は監視を継続し、固定ディレクトリの追従を無通信タイムアウトや停止信号で終了した場合は完了にしない。
- 起動時に `nice +10` に下げ、Linux では `ionice -c3`（idle）を試す。1 回に読むレコード数は `--max-records-per-poll` で制限する。
- 観測モード（PSW/Grid/OTF 等）は progress の `observation_progress.json` から読む。OTF では統合窓（既定 5 s）ごとにスペクトルを更新し、それ以外では ON ブロックが終わるごとに更新する。`--observation-type` で上書きできる。

### 解析PC: rsync mirror と Viewer

```bash
bin/quicklook-mirror spectrometer-pc:/home/necst/quicklook --dest ~/quicklook_mirror --interval 2
bin/quicklook-viewer --root ~/quicklook_mirror --host 0.0.0.0 --port 8094
```

- mirror は 1 サイクルで 2 回 rsync を実行する。先に閉じた TP chunk（変更されないファイル）を `--ignore-existing` で、次に `latest/*`、status、flags を上書きで取得する。
- `mirror_status.json` は解析PC側だけのファイルで、rsync の対象から外している。
- 同期状態（live / delayed / stale / disconnected）は Viewer が表示のたびに現在時刻から判定し直す。mirror のプロセスが止まっても live のまま残らない。
- 同期の遅れで product status が変わることはない。

### Operator Console / Progress から開く

console と progress の app bar に `Quicklook ↗` リンクがある。リンク先は既定で同じホストの 8094 番ポートである。別のホストで Viewer を動かす場合は、一度だけ `?quicklook=http://analysis-pc:8094/` を付けて console を開く（ブラウザに保存される）。

### デモ

```bash
bin/quicklook-live-demo --mode PSW --open      # OTF は --mode OTF
```

合成データを実時間で書き込みながら、Producer と Viewer を 1 つのプロセスで動かす。`bin/quicklook-demo.py`（v3.12 参照シミュレータ）はそのまま残している。

## record.toml の `[quicklook]` セクション

`recording_window_setup.toml` に書く。記録ディレクトリに保存された `recording_window_setup.toml` を Producer が読む。`--quicklook-config` で別ファイルを指定することもできる。

```toml
[quicklook.defaults]
tp_ranges_kms = [[-30.0, 30.0]]
rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
otf_spectrum_integration_sec = 5.0
psw_grid_spectrum_update = "completed_on"
t_hot_k = 300.0

[[quicklook.groups]]
recording_group = "xffts_board1_12co21"   # = snapshot の stream_group_id
windows = ["12CO_J2_1"]
tp_ranges_kms = [[-40.0, 40.0]]
```

- 一致の優先順位は「group と window」＞「group」＞「window」＞「defaults」。
- 速度範囲が保存帯域の外にある場合や速度軸がない場合は、channel ベースの既定範囲を使う。その際 `validation_state = "warn"` と理由を `quicklook_config_resolved.json` に書く。
- replay 速度などの Viewer の好みはここに書かない。Viewer の URL パラメータとして保持する。

## systemd の設定例

分光計PC（Producer）:

```ini
[Unit]
Description=NECST spectral quicklook producer
After=network.target

[Service]
User=necst
Environment=NECST_RECORD_ROOT=/home/necst/data
Environment=NECST_PROGRESS_ROOT=/tmp/necst_progress
ExecStart=/home/necst/necst/bin/quicklook-producer --output-root /home/necst/quicklook
Nice=10
IOSchedulingClass=idle
CPUQuota=50%
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

解析PC（mirror と Viewer）:

```ini
[Service]
User=analysis
ExecStart=/opt/necst/bin/quicklook-mirror necst@spectrometer-pc:/home/necst/quicklook --dest /home/analysis/quicklook_mirror --interval 2
Restart=always
RestartSec=5
```

```ini
[Service]
User=analysis
ExecStart=/opt/necst/bin/quicklook-viewer --root /home/analysis/quicklook_mirror --host 0.0.0.0 --port 8094
Restart=always
```

rsync は鍵認証の ssh を前提とする。帯域を制限する場合は `--rsync-option=--bwlimit=2000` を付ける。

## データ契約

`docs/quicklook/ui_and_data_contract_ja.md` の構成に従う。実装で決めた細部は次のとおり。

- `timeseries/tp_chunk_<generation>_NNNNNN.npz`: product ごとに `t_i`（unix 秒）、`tp_i`、`m_i`（OBSMODE コード: HOT=0, OFF=1, ON=2, SKY=3, OTHER=4）、`f_i`（有限値の割合）を持つ。テーブルごとに記録の時刻が少しずつずれるため、設計書の共通時間軸 `[nproduct, ntime]` ではなく、product ごとの配列にした。時間ビンへのまとめは Viewer サーバが行う。
- `latest/tp_tail.npz`: 未確定の TP と、確定済み chunk の世代・最終番号。Viewer はマニフェストと同じ世代で、必要な chunk が揃った時点だけを表示する。最終出力が揃うまで、その世代の完了フラグは表示しない。
- Producer の再起動は、同じセッション ID の新しい世代として元の記録を先頭から読み直す。旧世代の出力は自動削除しないが、表示・積算には混ぜない。新 Viewer は従来形式のアーカイブも読める。ライブ運用では Producer と Viewer を同時に更新する。
- `latest/spectra_preview.npz`: product ごとに `axis_i`、`cur_i`、`mean_i`、`hot_i`、`off_i`、`on_i`（preview 点数）を持つ。JSON の数値配列は大きくなるため NPZ にした。メタ情報（unit の時刻、RMS、完了 unit 数）は `latest/product_status.json` の `spectra` に入れる。
- すべて `.tmp` に書いてから `os.replace` する。

## 設計書から変えた点

1. **Producer は記録済みファイルを読むだけのプロセスにした。** master plan v1 の「`SpectralData.record()` から `submit_nowait`」案は採らず、v3.8 の境界設計（`xffts_reader_and_producer_boundary_ja.md`）に従った。NECSTDB は固定長のレコードなので、差分読みで完全なレコードだけを確実に取り出せる。
2. **RMS は Producer で計算する。** master plan v1 は解析PCで計算する案だった。しかし v3.12 の方針（Producer で事前計算し、Viewer は描画するだけ）と合わせるためと、Direct local でも同じ表示にするため、Producer で計算する。計算量は product あたり preview 点数程度で小さい。
3. **較正は粗い chopper-wheel 法とした。** `Ta* = T_hot (ON − OFF) / (HOT − OFF)` で、HOT と OFF は直近に完了したブロックを使う。ON が OFF より先に来る順序にも対応する（最大 8 unit まで HOT/OFF を待つ）。`T_hot` の既定は 300 K。HOT − OFF が非正または非有限のチャンネルは除外し、全チャンネルが無効な ON は較正済みの数や平均に含めない。
4. **current と running mean は同じ較正済み unit の列から作る。** running mean は channel ごとの逐次平均（`mean += (cur − mean) / n`、NaN を除く）で、全履歴を足し直さない。
5. **TP ヒートマップは行ごとに色の範囲を決める。** board ごとに raw TP の桁が違うため、全 product で共通の範囲にすると変化が見えない。

## 未実装・制限

- Skydip、RadioPointing のフィット表示、repeat ごとの累積切り替え、family coadd は未実装である（データ契約は拡張できる形にしてある）。
- Producer は記録ディレクトリにある `spectral_recording_snapshot.toml` を使って速度軸を作る。snapshot が記録ディレクトリに保存されていない構成（recorder が別のPCで動いている等）では、`--quicklook-config` で範囲を指定するか、channel 軸の表示になる。
- `observation_type` を progress から読めない場合は `UNKNOWN` になり、スペクトルは ON ブロック単位で更新する。
- 実機の XFFTS での負荷試験（`acceptance_validation_plan_ja.md` の Gate 6、7）はまだ実施していない。

## テスト

`tests/quicklook/test_quicklook.py` は ROS なしで動く。

- NECSTDB の列配置、書きかけの末尾、ファイル縮小の扱い
- snapshot からの product と速度軸、snapshot がない場合の扱い、`[quicklook]` の優先順位
- 較正値、running mean、ON → OFF の順序、OTF の統合窓
- PSW/OTF の記録を通した処理、追記の追従
- Viewer API、rsync mirror（ローカル）、mirror が止まったときの stale 判定、ROS なしでのコマンド起動
