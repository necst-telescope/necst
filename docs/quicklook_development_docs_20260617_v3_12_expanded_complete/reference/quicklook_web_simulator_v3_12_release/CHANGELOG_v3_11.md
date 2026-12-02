# Quicklook Web Simulator v3.12

## Decision
v3.10 is rejected for practical use. Its staged all-product update was too slow for observation
review: users could see selected product quickly, but all-product thumbnails/status took too long
to become useful.

## v3.12 policy
v3.12 returns to the v3.9 all-product update model and removes the v3.10 staged-update path.
The goal is not to hide slow computation behind long "updating..." states, but to keep the UI
behavior predictable and useful for observers.

## Kept from earlier versions
- v3.8 replay advancement fix: Play actually advances time, Pause stops it, Play resumes.
- v3.9 caching improvements:
  - TP prefix sums for overview binning
  - running mean cache for completed spectra
  - current spectrum cache
  - preview velocity-axis cache
  - reduced canvas resize churn

## Explicitly not included
- v3.10 staged thumbnail/status update
- long-lived "updating..." tiles as the normal UI state
- one-product-per-heavy-frame all-product refresh

## Validation focus
- Replay advances after pressing Play.
- Pause stops the timer.
- OTF_LONG late-time overview can render thumbnails/status without staged update.
- Product selection remains responsive.
- No `spectraBundlePartial` or `STAGED_*` path remains in app.js.
