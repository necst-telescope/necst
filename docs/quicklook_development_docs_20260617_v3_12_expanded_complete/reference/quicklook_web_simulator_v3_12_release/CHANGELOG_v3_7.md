# Quicklook Simulator v3.7

## Replay speed correction

- Replay clock now advances from actual wall-clock elapsed time.
- Rendering cadence is separated from simulation-time advancement.
- If a frame is slow, the next tick catches up rather than slowing the replay.
- Added 3x replay speed option.
- Kept v3.6 interaction fix: menus and product selection remain responsive during replay.
