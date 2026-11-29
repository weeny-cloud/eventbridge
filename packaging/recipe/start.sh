#!/bin/sh
set -eu
umask 077
data_dir="${WEENY_DATA_DIR:-/data/invoice-events}"
python3 workflow.py config "$data_dir/config.json"
exec ./weeny-eventbridge serve --listen 127.0.0.1:8700 \
  --config "$data_dir/config.json" --data-dir "$data_dir"
