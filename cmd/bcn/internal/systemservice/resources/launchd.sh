#!/bin/sh
# {{ .ManagedMarker }}
set -eu

directory=$BCN_HOME
if [ -n "${BCN_ENV_FILE:-}" ] && [ -f "$BCN_ENV_FILE" ]; then
    set -a
    . "$BCN_ENV_FILE"
    set +a
fi

export BCN_HOME="$directory"
export BCN_SYSTEM_SERVICE=1
exec "$BCN_EXECUTABLE" run --home "$BCN_HOME"
