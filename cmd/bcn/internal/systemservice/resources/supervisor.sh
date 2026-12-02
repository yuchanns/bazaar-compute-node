#!/bin/sh
# {{ .ManagedMarker }}
set -eu

executable=""
home=""
while [ "$#" -gt 0 ]; do
    case "$1" in
        --executable)
            executable="$2"
            shift 2
            ;;
        --home)
            home="$2"
            shift 2
            ;;
        *)
            printf 'system service supervisor: unknown argument: %s\n' "$1" >&2
            exit 2
            ;;
    esac
done

if [ -z "$executable" ] || [ -z "$home" ]; then
    printf 'system service supervisor: --executable and --home are required\n' >&2
    exit 2
fi

running="$home/bcn.running"
stopping=0
child=""
sleeper=""

stop_handler() {
    stopping=1
    if [ -n "$child" ]; then
        kill -TERM "$child" 2>/dev/null || true
    fi
    if [ -n "$sleeper" ]; then
        kill -TERM "$sleeper" 2>/dev/null || true
    fi
}

trap stop_handler INT TERM

refresh() {
    tmp=$(mktemp "$home/.bcn.running.XXXXXX") || return 1
    if ! cat -- "$executable" > "$tmp"; then
        rm -f "$tmp"
        return 1
    fi
    if ! chmod 0700 "$tmp"; then
        rm -f "$tmp"
        return 1
    fi
    if ! mv -f "$tmp" "$running"; then
        rm -f "$tmp"
        return 1
    fi
}

while [ "$stopping" -eq 0 ]; do
    if refresh; then
        if [ "$stopping" -ne 0 ]; then
            break
        fi
        "$running" run --home "$home" </dev/null &
        child=$!
        printf 'system service supervisor started pid=%s\n' "$child"
        if [ "$stopping" -ne 0 ]; then
            kill -TERM "$child" 2>/dev/null || true
        fi
        code=0
        while :; do
            wait "$child" && code=0 || code=$?
            if [ "$stopping" -ne 0 ] && kill -0 "$child" 2>/dev/null; then
                kill -TERM "$child" 2>/dev/null || true
                continue
            fi
            break
        done
        child=""
        printf 'system service supervisor child exited code=%s\n' "$code"
    else
        printf 'system service supervisor launch failed\n'
    fi
    if [ "$stopping" -eq 0 ]; then
        sleep 1 &
        sleeper=$!
        wait "$sleeper" 2>/dev/null || true
        sleeper=""
    fi
done
