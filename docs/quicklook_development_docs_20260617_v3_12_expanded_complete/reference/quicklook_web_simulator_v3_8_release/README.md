# NECST/XFFTS Quicklook Simulator v3.8

This is the integrated quicklook UI simulator based on the v3.8 development specification.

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
cd quicklook_web_simulator_v3_5_release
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


## v3.8 interaction fix

Replay no longer performs full thumbnail/status DOM rebuilds on every tick. Controls pause replay on pointerdown/focus, so menu and product selection remain responsive during replay.


## v3.8 replay speed correction

Replay speed is now based on actual wall-clock elapsed time rather than an assumed fixed timer interval. If a redraw is slow, the next clock tick catches up, so replay no longer appears slower just because rendering took longer. Plot redraw cadence is separated from the replay clock.


## v3.8 replay fix

- Fixes the v3.7 regression where replay did not advance because the render-cadence constant and replay clock state variables were not declared.
- Adds dynamic replay tick validation: Play advances time, Pause stops time, second Play advances again.
- Keeps v3.6 interaction responsiveness changes.
