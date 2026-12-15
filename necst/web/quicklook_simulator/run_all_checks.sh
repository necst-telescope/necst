#!/usr/bin/env bash
set -euo pipefail
node --check app.js
python3 run_static_checks_v35.py
node run_v35_logic_checks.js
node run_status_checks.js
node run_replay_pause_checks.js
node run_data_source_checks.js
node run_interaction_responsiveness_checks.js

node run_replay_speed_checks.js
node run_replay_advancement_checks.js
node run_product_pause_option_checks.js
python3 run_v311_regression_checks.py

