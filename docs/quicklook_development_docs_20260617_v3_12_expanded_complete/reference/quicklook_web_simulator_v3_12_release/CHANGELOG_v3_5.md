# Quicklook Simulator v3.5 implementation notes

## Major additions from v2.24

1. RadioPointing
   - `RADIO_POINTING_SCAN`: OTF-like completed integration-window update.
   - `RADIO_POINTING_POINT`: PSW/Grid-like completed point update.

2. Repeat accumulation
   - `current_repeat`
   - `all_repeats`
   - `both`
   - Repeat boundary and repeat count are shown in the summary and mode explanation.

3. Skydip runtime mode
   - Skydip is not modeled as a file-based `.obs` observation.
   - It uses runtime/default metadata.
   - Display is airmass vs rough Tsky plus rough tau guide, not normal ON averaging.

4. Data source modes
   - Direct local / spectrometer PC
   - rsync every 1/5/10 s
   - bursty rsync with deterministic jitter

## Important limitations

- This simulator does not decode real XFFTS raw files.
- It models the quicklook UI/data contract and timing behavior.
- Real implementation still needs a read-only complete-record adapter for actual XFFTS/record output.
