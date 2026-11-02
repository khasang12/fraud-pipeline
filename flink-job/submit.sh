#!/bin/sh
# Submits the job once; re-running `make up` must not start a second copy.
set -eu
JM=jobmanager:8081
if flink list -r -m "$JM" 2>/dev/null | grep -q 'fraud-pipeline'; then
  echo "fraud-pipeline already running"
  exit 0
fi
exec flink run -d -m "$JM" -py /opt/job/job/main.py -pyexec /opt/venv/bin/python
