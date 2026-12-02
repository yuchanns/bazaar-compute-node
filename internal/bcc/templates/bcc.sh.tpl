#!/bin/sh
set -eu
export BCN_AGENT_ID={{.AgentID}}
export BCN_AGENT_MODE={{.Mode}}
_bcn_default_endpoint={{.Endpoint}}
_bcn_raw_endpoint="${BCN_ENDPOINT:-}"
_bcn_sock="${_bcn_raw_endpoint:-$_bcn_default_endpoint}"
case "$_bcn_sock" in
  unix://*) _bcn_sock="${_bcn_sock#unix://}" ;;
esac
if [ -z "$_bcn_sock" ]; then
  printf 'Error: BCN_ENDPOINT is not set\nCode: LOCAL_ENDPOINT_REQUIRED\n' >&2
  exit 1
fi
umask 077
_bcn_tmp=$(mktemp -d "${TMPDIR:-/tmp}/bcc.XXXXXX")
trap 'rm -rf "$_bcn_tmp"' EXIT HUP INT TERM
_bcn_cfg="$_bcn_tmp/curl.cfg"
_bcn_hdr="$_bcn_tmp/headers"
_bcn_body="$_bcn_tmp/body"
_bcn_err="$_bcn_tmp/curl.err"
_bcn_b64() {
  printf 'x%s' "$1" | base64 | tr -d '\r\n'
}
{
  printf 'header = "Expect:"\n'
  printf 'header = "X-BCN-CWD-B64: %s"\n' "$(_bcn_b64 "$(pwd)")"
  printf 'header = "X-BCN-Env-Agent-Id-B64: %s"\n' "$(_bcn_b64 "${BCN_AGENT_ID:-}")"
  printf 'header = "X-BCN-Env-Agent-Mode-B64: %s"\n' "$(_bcn_b64 "${BCN_AGENT_MODE:-}")"
  printf 'header = "X-BCN-Env-Actor-Id-B64: %s"\n' "$(_bcn_b64 "${BCN_ACTOR_ID:-}")"
  printf 'header = "X-BCN-Env-Runtime-Session-Id-B64: %s"\n' "$(_bcn_b64 "${BCN_RUNTIME_SESSION_ID:-}")"
  printf 'header = "X-BCN-Env-Command-Capability-B64: %s"\n' "$(_bcn_b64 "${BCN_COMMAND_CAPABILITY:-}")"
  printf 'header = "X-BCN-Env-Endpoint-B64: %s"\n' "$(_bcn_b64 "$_bcn_raw_endpoint")"
  printf 'header = "X-BCN-Env-Tz-B64: %s"\n' "$(_bcn_b64 "${TZ:-}")"
} >"$_bcn_cfg"
_bcn_want_stdin=0
if [ "$#" -ge 2 ] && [ "$1" = "message" ] && [ "$2" = "send" ]; then
  _bcn_want_stdin=1
fi
for _bcn_arg in "$@"; do
  case "$_bcn_arg" in
    -h|--help|--send-draft)
      _bcn_want_stdin=0
      ;;
  esac
  printf 'header = "X-BCN-Arg-B64: %s"\n' "$(_bcn_b64 "$_bcn_arg")" >>"$_bcn_cfg"
done
_bcn_rc=0
if [ "$_bcn_want_stdin" = "1" ] && [ ! -t 0 ]; then
  curl -sS --http1.1 --unix-socket "$_bcn_sock" -X POST -K "$_bcn_cfg" -D "$_bcn_hdr" -o "$_bcn_body" --data-binary @- "http://bcn/bcc" 2>"$_bcn_err" || _bcn_rc=$?
else
  curl -sS --http1.1 --unix-socket "$_bcn_sock" -X POST -K "$_bcn_cfg" -D "$_bcn_hdr" -o "$_bcn_body" --data-binary "" "http://bcn/bcc" 2>"$_bcn_err" || _bcn_rc=$?
fi
if [ "$_bcn_rc" -ne 0 ]; then
  if [ -z "$_bcn_raw_endpoint" ]; then
    printf 'Error: BCN_ENDPOINT is not set\nCode: LOCAL_ENDPOINT_REQUIRED\n' >&2
  else
    cat "$_bcn_err" >&2
  fi
  exit 1
fi
_bcn_exit=$(tr -d '\r' <"$_bcn_hdr" | awk -F': *' 'tolower($1)=="x-bcn-exit-code"{print $2; exit}')
_bcn_stream=$(tr -d '\r' <"$_bcn_hdr" | awk -F': *' 'tolower($1)=="x-bcn-stream"{print tolower($2); exit}')
if [ -z "$_bcn_exit" ]; then
  cat "$_bcn_body" >&2
  exit 1
fi
if [ "$_bcn_stream" = "stderr" ]; then
  cat "$_bcn_body" >&2
else
  cat "$_bcn_body"
fi
exit "$_bcn_exit"
