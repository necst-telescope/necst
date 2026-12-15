# NECST/XFFTS Quicklook Simulator v3.12

This is the integrated quicklook UI simulator based on the v3.12 development specification.

## Implemented modes

- PSW
- Grid short / Grid long
- OTF short / OTF long
- RadioPointing scan
  - Uses the same completed integration-window spectrum update model as OTF.
- RadioPointing point
  - Uses the same completed ON-point spectrum update model as PSW/Grid.
- Skydip runtime command
  - Does not use an observation script `.obs`.
  - Displays HOT before/after, SKY elevation points, airmass, rough Tsky, and rough opacity guide.

## Implemented operational concepts

- Direct local / spectrometer PC mode
- rsync-delayed analysis PC modes
- complete-record availability model
- observed time vs available data time
- repeat accumulation scope
  - current repeat
  - all repeats
  - both
- OTF/RP scan spectrum integration window selector
- Product status separated from data-source/sync status
- TP monitor and OBSMODE bar using the same horizontal time-axis margin

## Run

```bash
cd quicklook_web_simulator_v3_12_release
python3 -m http.server 8000
```

Open:

```text
http://localhost:8000/
```

## Validation

```bash
node --check app.js
node run_v35_logic_checks.js
node run_status_checks.js
node run_replay_pause_checks.js
node run_data_source_checks.js
```

The simulator is standalone HTML/CSS/JS and does not contact real NECST/XFFTS devices.


## v3.12 interaction fix

Replay no longer performs full thumbnail/status DOM rebuilds on every tick. Controls pause replay on pointerdown/focus, so menu and product selection remain responsive during replay.


## v3.12 replay speed correction

Replay speed is now based on actual wall-clock elapsed time rather than an assumed fixed timer interval. If a redraw is slow, the next clock tick catches up, so replay no longer appears slower just because rendering took longer. Plot redraw cadence is separated from the replay clock.


## v3.12 replay fix

- Fixes the v3.7 regression where replay did not advance because the render-cadence constant and replay clock state variables were not declared.
- Adds dynamic replay tick validation: Play advances time, Pause stops time, second Play advances again.
- Keeps v3.6 interaction responsiveness changes.

## v3.12 performance update

Long-observation rendering was optimized with TP prefix sums, completed-unit spectrum caches, incremental running means, preview-axis caches, and canvas resize suppression. Run `node run_performance_checks_v39.js` for the long-view cache/performance smoke test.


## v3.12 rollback note

v3.10 staged-update behavior was rejected because all-product thumbnails/status became too slow to be useful. v3.12 is based on the v3.9 cache model and intentionally removes the staged update path.


## v3.12 product pause fix

The `pause on product click` checkbox now controls product selection as intended.

- Checked: product dropdown, thumbnail, and Product status row selection pause replay.
- Unchecked: product selection changes the selected product while replay continues.
- Other controls still pause replay, because changing scenario/time/ranges while replay is running is error-prone.

Validation: `run_product_pause_option_checks.js` verifies both checked and unchecked behavior.
