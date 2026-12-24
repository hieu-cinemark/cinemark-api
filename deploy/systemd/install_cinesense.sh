#!/bin/bash
# Installs the CineSense v2 labelling timer on the VPS. Prerequisites:
#   - models/cinesense-v2/ (output of scripts/tools/export_cinesense.py) copied to /opt/cinemark-api/models/ (not in git)
#   - torch (CPU) + transformers installed in /opt/cinemark-api/.venv (requirements-ml.txt)
# Does NOT stop the old cinemark-visobert / cinemark-aspects(stage) / cinemark-negtarget timers - see README.md (CineSense section).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR=/opt/cinemark-api

test -f "$APP_DIR/models/cinesense-v2/cinesense_config.json" || { echo "missing $APP_DIR/models/cinesense-v2 - copy the model first"; exit 1; }
test -f "$APP_DIR/models/cinesense-v2/model.pt" || { echo "missing $APP_DIR/models/cinesense-v2/model.pt - copy the model first"; exit 1; }
"$APP_DIR/.venv/bin/python" -c "import torch, transformers" || { echo "torch/transformers not installed in $APP_DIR/.venv"; exit 1; }

sudo cp "$SCRIPT_DIR/cinemark-cinesense.service" "$SCRIPT_DIR/cinemark-cinesense.timer" /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now cinemark-cinesense.timer

echo "Installed. Useful commands:"
echo "  systemctl list-timers cinemark-cinesense.timer     # next run"
echo "  sudo systemctl start cinemark-cinesense.service     # run once now"
echo "  journalctl -u cinemark-cinesense -n 30 --no-pager   # last run"
