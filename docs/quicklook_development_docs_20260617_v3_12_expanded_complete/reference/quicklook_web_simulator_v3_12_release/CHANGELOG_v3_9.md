# CHANGELOG v3.12

## Purpose
Improve long-observation rendering performance without changing the v3.8 UI semantics.

## Main changes
- Added cumulative TP prefix caches for raw, log10 raw, and OBSMODE-normalized TP.
  - Long overview binning now uses prefix sums and mode-count prefixes.
  - TP binning cost is reduced from scanning all displayed dumps to product x visible bins.
- Reworked completed-spectrum averaging into an incremental running-mean cache.
  - `all completed` spectra extend from the previous cached count.
  - Replay advancement no longer clears the running average cache every tick.
- Added current completed-unit spectrum cache.
  - Current spectra are keyed by product and completed unit.
  - Repeated draws in the same completed unit reuse the same spectrum.
- Added preview axis cache.
  - Preview channel, velocity, and fractional x arrays are computed once per product axis.
- Optimized synthetic spectrum generation.
  - Source evolution is computed per completed unit/sample, not per preview point.
- Reduced canvas backing-store churn.
  - Canvas width/height are reset only when the displayed size changes.

## Preserved from v3.8
- Play replay advances time.
- Pause replay stops the timer.
- Menus and product selection pause replay and remain responsive.
- Direct local / rsync data-source semantics are unchanged.
- RadioPointing, repeat accumulation, and Skydip runtime semantics are unchanged.

## Caveat
Cold-jumping directly to a late time in a long observation can still require a one-time catch-up of the running mean, especially for all-product thumbnails. The intended production architecture avoids this by having QuicklookProducer maintain the running means incrementally as complete records arrive.
