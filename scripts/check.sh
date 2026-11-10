#!/bin/sh
set -eu
# Host-side developer/CI orchestration, never called from a quality container.
# prepare may download official pinned images/Go dependencies. test/demo forbid
# container networking and host binds; PostgreSQL lives only in owned tmpfs.
if [ "$#" -gt 1 ]; then
  echo 'usage: sh scripts/check.sh [prepare|test|demo|all]' >&2
  exit 2
fi
phase=${1:-all}
case "$phase" in prepare|test|demo|all) ;; *)
  echo 'usage: sh scripts/check.sh [prepare|test|demo|all]' >&2
  exit 2
esac
protocolo_source_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
if [ "$phase" = prepare ] || [ "$phase" = all ]; then
  docker build -t protocolo-tramitacao-ledger:check "$protocolo_source_root"
fi
if [ "$phase" = test ] || [ "$phase" = all ]; then
  docker run --rm --pull=never --network none --cap-drop ALL \
    --security-opt no-new-privileges --pids-limit 256 --memory 1g --cpus 2 \
    --read-only --tmpfs /tmp:rw,exec,nosuid,nodev,size=512m,uid=1000,gid=1000 \
    protocolo-tramitacao-ledger:check /opt/protocolo-bin/qualityguard runtime-test
fi
if [ "$phase" = demo ] || [ "$phase" = all ]; then
  docker run --rm --pull=never --network none --cap-drop ALL \
    --security-opt no-new-privileges --pids-limit 256 --memory 1g --cpus 2 \
    --read-only --tmpfs /tmp:rw,exec,nosuid,nodev,size=512m,uid=1000,gid=1000 \
    protocolo-tramitacao-ledger:check protocolo-tramitacao-ledger demo --assert
fi
