# Quicklook Simulator v3.8

## Fixed
- v3.7 replay regression: Play button created a timer, but the first advancing tick raised `ReferenceError: REPLAY_LIGHT_RENDER_INTERVAL_MS is not defined`, so replay appeared not to move.
- Added missing replay clock state declarations: `replayLastWallMs`, `replayDumpRemainder`, `lastLightRenderMs`.

## Verified
- Play advances `state.t`.
- Pause clears the timer and stops further time advance.
- Second Play advances again.
- Interaction responsiveness changes from v3.6 remain.
