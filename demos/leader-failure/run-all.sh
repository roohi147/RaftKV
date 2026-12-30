#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

cleanup_on_exit() {
  "${SCRIPT_DIR}/99-cleanup.sh" >/dev/null 2>&1 || true
}
trap cleanup_on_exit EXIT

"${SCRIPT_DIR}/01-start-cluster.sh"
"${SCRIPT_DIR}/02-write-data.sh"
"${SCRIPT_DIR}/03-find-leader.sh"
"${SCRIPT_DIR}/04-kill-leader.sh"
"${SCRIPT_DIR}/05-verify-election.sh"
"${SCRIPT_DIR}/06-verify-data.sh"
"${SCRIPT_DIR}/07-restart-follower.sh"
"${SCRIPT_DIR}/08-verify-catchup.sh"

printf "\033[1;32m[PASS]\033[0m Leader failure and recovery demonstration completed successfully.\n"
