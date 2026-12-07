#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
[[ $(uname -s) == Linux && $(uname -m) == x86_64 && -f /etc/os-release ]] || exit 64
. /etc/os-release
[[ $ID == amzn && $VERSION_ID == 2023 && $EUID == 0 ]] || exit 64
export PYTHONDONTWRITEBYTECODE=1
unset PYTHONOPTIMIZE PYTHONPATH PYTHONHOME
exec bash ./bootstrap.sh
