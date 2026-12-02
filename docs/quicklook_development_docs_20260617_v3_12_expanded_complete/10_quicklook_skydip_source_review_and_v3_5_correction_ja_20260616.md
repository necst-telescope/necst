# Quicklook v3.5 Skydip source review and correction（2026-06-16）

## 結論

Skydip は、現行ソース上では `.obs` 観測指示書を使う file-based observation ではない。
したがって、v3.4 で `recording_window.toml` の `[quicklook.modes.skydip]` に skydip 設定を入れた案は誤解を招く。

v3.5 では、Skydip quicklook 設定を以下のどちらかから解決する仕様に修正する。

1. Skydip 実行時引数（例: `skydip -i ... --tp_range ...`）
2. 観測所側の runtime/default quicklook 設定（例: `quicklook_runtime_defaults.toml`）

`recording_window.toml` の quicklook section は、OTF/PSW/Grid/RadioPointing など、recording window / line / product と結びつく file-based spectral observations に限定する。

## ソース確認結果

### 1. Skydip CLI は `-f/--file` を持たない

対象: `necst/bin/skydip.py`

確認内容:

- CLI examples は `skydip -i 2` および `skydip -i 10 --tp_range ...`。
- argparse には `--integ`, `--channel`, `--tp_range` があるが、`-f/--file` はない。
- `Skydip(integ_time=args.integ, ch=args.channel, tp_range=args.tp_range)` を直接生成している。

したがって、Skydip は観測指示書ファイルから parameter を読む構造ではない。

### 2. Skydip procedure は `FileBasedObservation` ではなく `Observation` を直接継承する

対象: `necst/procedures/observations/skydip.py`

確認内容:

- `class Skydip(Observation):`
- `observation_type = "Skydip"`
- `elevations = [70, 50, 40, 30, 25, 22, 20]`
- runtime encoder position から az を固定し、HOT before / SKY elevations / HOT after の progress plan を内部生成する。
- `_obs_file` は使っていない。

### 3. File-based observation は OTF/RadioPointing/PSW/Grid に限定される

対象: `necst/procedures/observations/file_based.py`

確認内容:

- `FileBasedObservation.__init__` は `kwargs["file"]` を受け取り、`self.SpecParser.from_file(file)` を呼ぶ。
- このクラスを継承するのは `OTF`, `RadioPointing`, `PSW`, `Grid`。
- `Skydip` はこのファイルに含まれない。

### 4. RadioPointing は file-based で、scan/point の分岐がソース上にある

対象: `bin/radio_pointing.py`, `neclib/coordinates/observations/radio_pointing.py`

確認内容:

- CLI は `-f/--file` required。
- `RadioPointingSpec.observe()` は `method > 0` なら `_points()`、`method <= 0` なら `_scan()` を使う。
- `_points()` は ON point の列を返す。
- `_scan()` は Az方向・El方向の2本の scan waypoint を返す。

したがって、v3.4 の「radio pointing scan は OTF型、point は PSW/Grid型」という仕様は妥当。

### 5. Repeat は file-based specs に存在するが、Skydip には同じ意味では存在しない

対象: `neclib/coordinates/observations/psw.py`, `radio_pointing.py`, `otf.py`, `grid.py`

確認内容:

- PSW/RadioPointing は `self["n"]` を repeat count として observe loop に使う。
- OTF は `n` を scan line count として使う実装であり、PSW/Grid 的な repeat と完全同義ではない。
- Skydip は固定 elevation list を内部に持つため、観測指示書の `n` repeat と同一視してはいけない。

## v3.5 の仕様修正

### Skydip quicklook config source

Skydip は以下の優先順位で quicklook parameter を解決する。

1. CLI/runtime argument: `--tp_range`, `--integ`, optional future `--quicklook-config`
2. observatory quicklook runtime defaults: `quicklook_runtime_defaults.toml`
3. built-in safe defaults

recording window TOML は使用しない。

### Skydip product handling

Skydip は spectral line product を中心にした通常観測とは違い、airmass plot と opacity fit が主である。
ただし、XFFTS stream/product 単位で raw TP / rough Tsky を表示する必要はある。
したがって product catalog は LO/stream metadata から作れるが、TP/RMS range は record window group ではなく skydip runtime/default config から解決する。

### UI

Skydip UI は通常観測の「Rough calibrated spectra thumbnails」を主役にしない。
主表示は以下。

- x-axis: airmass = 1/sin(elevation)
- y-axis: Tsky rough [K] or normalized TP
- point color/shape: product family / stream group
- fit overlay: rough single-slab opacity fit
- summary: tau rough, residual, fit status, number of valid sky points
- side panel: latest HOT before/after, selected product raw spectrum if needed

### Acceptance

Skydip acceptance では以下を必須にする。

- `.obs` / recording window quicklook section が無くても動く。
- progress plan の `geometry.kind = skydip_elevation` を使って elevation / airmass を復元できる。
- HOT before / HOT after を別々に表示できる。
- 点数不足では product warn ではなく skydip fit status = waiting/watch とする。
