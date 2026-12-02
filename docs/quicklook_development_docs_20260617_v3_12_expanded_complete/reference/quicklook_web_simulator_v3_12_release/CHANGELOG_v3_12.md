# Quicklook Web Simulator v3.12

## Fix
`pause on product click` now actually controls product selection.

- If checked: selecting a product from the dropdown, thumbnail, or Product status row pauses replay.
- If unchecked: product selection changes the selected product while replay continues.
- Other control interactions still pause replay to avoid accidental changes while the simulation time is moving.

## Cause
`selectProduct()` always called `pauseReplay()`, and `productSelect` was also included in the generic interaction-pause handler. Therefore the checkbox value had no effect.
