#!/usr/bin/env bash

CMD=$(basename "$0")
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

export DIRENV_LOG_FORMAT=
exec direnv exec "$SCRIPT_DIR" "$CMD" "$@"

