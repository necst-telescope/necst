# CHANGELOG v3.6

## Fixed
- Replay-time UI interaction was blocked by full redraws.
- Replay now uses `renderReplayFrame()`, which updates lightweight plots every tick but throttles heavy DOM rebuilds such as thumbnails and product status.
- Controls pause replay immediately on pointerdown/focus so menu and product selection remain responsive.
- Product thumbnail and status row selection use pointerdown in addition to click.
- Heavy thumbnail/status redraws are limited by `HEAVY_RENDER_INTERVAL_MS`.

## Preserved
- v3.5 mode semantics: RadioPointing scan/point, repeat accumulation, Skydip runtime, Direct local / rsync data source.
- TP monitor and OBSMODE bar shared time margin.
- Product status and sync status remain separate.
