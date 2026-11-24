#!/bin/zsh
# Stage 1 of APPS-NEW-PROTOCOL-PLAN.md on this machine: builds the scripted
# device (examples/rfed_device.rs) and runs tests/rfed_device/checks.py
# against a node of RFed's standard, on 127.0.0.1 only.
#
#   tests/rfed_device/run.sh <RFed-python folder> <python with RNS and LXMF> [today's rfed program] [apns_bridge]
#
#   today's rfed:  RFed-rust's rfed, for the version check (- to leave it out)
#   apns_bridge:   the Apple bridge of RFed-rust push-new-form, for stage 2's wakes
#   RFED_RUN=dir   the run's folder (default target/rfed_device_runs/<time>)
#
# Exit 0 only if every check passes.
set -u
cd "$(dirname "$0")/../.."
[ $# -ge 2 ] || { echo "usage: $0 <RFed-python folder> <python> [today's rfed|-] [apns_bridge]"; exit 2; }
mkdir -p target
cargo build --offline --example rfed_device > target/rfed_device_build.log 2>&1 \
  || { tail -30 target/rfed_device_build.log; exit 1; }
RUN="${RFED_RUN:-$PWD/target/rfed_device_runs/$(date +%Y%m%d-%H%M%S)}"
PY="$2"
MORE=()
[ $# -ge 3 ] && [ "$3" != "-" ] && MORE+=(--old-node "$3")
[ $# -ge 4 ] && MORE+=(--bridge "$4")
exec "$PY" tests/rfed_device/checks.py --device target/debug/examples/rfed_device \
  --rfed-python "$1" --python "$PY" --rnsd "$(dirname "$PY")/rnsd" --run "$RUN" "${MORE[@]}"
