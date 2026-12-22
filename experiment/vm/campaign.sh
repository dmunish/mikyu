#!/bin/bash
# On the VM. campaign.sh '<command>' runs the command in the checkout, uploads results every 30 min and at the end, then always deallocates the VM.
set -ex
export PATH=$PATH:/snap/bin
cd /home/tune/mikyu
U="bash experiment/vm/upload.sh"
( while sleep 1800; do $U progress.tgz || true; done ) & UP=$!
finish() {
  code=$?; set +e; kill $UP
  echo "CAMPAIGN ENDED with status $code"
  for _ in 1 2 3 4 5; do $U "final-$(date -u +%Y%m%dT%H%M).tgz" && break; sleep 60; done
  for _ in 1 2 3 4 5; do $U deallocate && break; sleep 60; done
}
trap finish EXIT
trap 'exit 143' TERM INT
go build -o experiment/bin/ ./cmd/mikyu ./experiment/tuner ./experiment/phase0
bash -exc "$1"
