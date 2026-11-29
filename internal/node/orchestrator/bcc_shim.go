package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
)

const maxBCCStdinBytes = 16 << 20 // 16 MiB

func (o *Orchestrator) registerBCCHTTP() {
	o.ipcServer.SetHTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/bcc" {
			w.Header().Set("X-BCN-Exit-Code", "1")
			w.Header().Set("X-BCN-Stream", "stderr")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "Error: unknown IPC HTTP endpoint\nCode: METHOD_NOT_FOUND\n")
			return
		}

		token, err := decodeBCCTokenHeader(r.Header)
		if err != nil || token == "" {
			w.Header().Set("X-BCN-Exit-Code", "1")
			w.Header().Set("X-BCN-Stream", "stderr")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "Error: invalid or missing session token\nCode: UNAUTHORIZED\n")
			return
		}
		claims, ok := o.ipcServer.ValidateToken(token)
		if !ok {
			w.Header().Set("X-BCN-Exit-Code", "1")
			w.Header().Set("X-BCN-Stream", "stderr")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "Error: invalid or expired session token\nCode: UNAUTHORIZED\n")
			return
		}

		if rawAgentID := strings.TrimSpace(r.Header.Get("X-BCN-Agent-ID-B64")); rawAgentID != "" {
			dec, err := base64.StdEncoding.DecodeString(rawAgentID)
			if err != nil {
				w.Header().Set("X-BCN-Exit-Code", "2")
				w.Header().Set("X-BCN-Stream", "stderr")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, "Error: invalid X-BCN-Agent-ID-B64 header\nCode: INVALID_REQUEST\n")
				return
			}
			if string(dec) != claims.AgentID {
				w.Header().Set("X-BCN-Exit-Code", "1")
				w.Header().Set("X-BCN-Stream", "stderr")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "Error: agent binding is invalid\nCode: AGENT_BINDING_MISMATCH\n")
				return
			}
		}
		if rawAgentMode := strings.TrimSpace(r.Header.Get("X-BCN-Agent-Mode-B64")); rawAgentMode != "" {
			dec, err := base64.StdEncoding.DecodeString(rawAgentMode)
			if err != nil {
				w.Header().Set("X-BCN-Exit-Code", "2")
				w.Header().Set("X-BCN-Stream", "stderr")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, "Error: invalid X-BCN-Agent-Mode-B64 header\nCode: INVALID_REQUEST\n")
				return
			}
			if string(dec) != claims.Mode {
				w.Header().Set("X-BCN-Exit-Code", "1")
				w.Header().Set("X-BCN-Stream", "stderr")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "Error: agent mode binding is invalid\nCode: AGENT_BINDING_MISMATCH\n")
				return
			}
		}

		var workDir string
		if rawCWD := strings.TrimSpace(r.Header.Get("X-BCN-CWD-B64")); rawCWD != "" {
			dec, err := base64.StdEncoding.DecodeString(rawCWD)
			if err != nil {
				w.Header().Set("X-BCN-Exit-Code", "2")
				w.Header().Set("X-BCN-Stream", "stderr")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, "Error: invalid X-BCN-CWD-B64 header\nCode: INVALID_REQUEST\n")
				return
			}
			workDir = string(dec)
		}

		rawArgs := r.Header.Values("X-BCN-Arg-B64")
		args := make([]string, 0, len(rawArgs))
		for _, hdrVal := range rawArgs {
			for _, enc := range strings.Split(hdrVal, ",") {
				dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(enc))
				if err != nil {
					w.Header().Set("X-BCN-Exit-Code", "2")
					w.Header().Set("X-BCN-Stream", "stderr")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, "Error: invalid X-BCN-Arg-B64 header\nCode: INVALID_REQUEST\n")
					return
				}
				args = append(args, string(dec))
			}
		}

		stdinBytes, err := io.ReadAll(io.LimitReader(r.Body, maxBCCStdinBytes+1))
		if err != nil {
			w.Header().Set("X-BCN-Exit-Code", "1")
			w.Header().Set("X-BCN-Stream", "stderr")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, "Error: read stdin body: %v\nCode: INVALID_REQUEST\n", err)
			return
		}
		if len(stdinBytes) > maxBCCStdinBytes {
			w.Header().Set("X-BCN-Exit-Code", "1")
			w.Header().Set("X-BCN-Stream", "stderr")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = io.WriteString(w, "Error: message body exceeds maximum IPC size\nCode: BODY_TOO_LARGE\n")
			return
		}

		client := &bcc.Client{
			Invoker: func(callCtx context.Context, method string, params any, out any) error {
				return o.ipcServer.CallInProcess(callCtx, token, method, params, out)
			},
		}

		var stdoutBuf, stderrBuf bytes.Buffer
		exitCode := bcc.RunCLI(r.Context(), client, args, bytes.NewReader(stdinBytes), &stdoutBuf, &stderrBuf, bcc.CLIOptions{
			WorkDir: workDir,
			Mode:    claims.Mode,
			Extra: map[string]bcc.SubcommandHandler{
				"reminder": reminder.CLISubcommand(),
				"node":     NodeBCCSubcommand(),
			},
		})

		stream := "stdout"
		out := stdoutBuf.Bytes()
		if stderrBuf.Len() > 0 && (exitCode != 0 || stdoutBuf.Len() == 0) {
			stream = "stderr"
			out = stderrBuf.Bytes()
		}
		w.Header().Set("X-BCN-Exit-Code", strconv.Itoa(exitCode))
		w.Header().Set("X-BCN-Stream", stream)
		w.WriteHeader(http.StatusOK)
		if len(out) > 0 {
			_, _ = w.Write(out)
		}
	}))
}

func decodeBCCTokenHeader(h http.Header) (string, error) {
	if enc := strings.TrimSpace(h.Get("X-BCN-Token-B64")); enc != "" {
		dec, err := base64.StdEncoding.DecodeString(enc)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(dec)), nil
	}
	return strings.TrimSpace(h.Get("X-BCN-Token")), nil
}

const unixBCCShimBody = `if [ -z "${BCN_IPC_ENDPOINT:-}" ]; then
  printf 'Error: BCN_IPC_ENDPOINT is not set\nCode: IPC_NOT_CONFIGURED\n' >&2
  exit 1
fi
if [ -z "${BCN_SESSION_TOKEN:-}" ]; then
  printf 'Error: BCN_SESSION_TOKEN is not set\nCode: SESSION_REQUIRED\n' >&2
  exit 1
fi

umask 077
tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/bcc.XXXXXX")
trap 'rm -rf "$tmp_dir"' EXIT HUP INT TERM

hdr_file="$tmp_dir/headers"
body_file="$tmp_dir/body"
cfg_file="$tmp_dir/curl.cfg"

b64() {
  printf '%s' "$1" | base64 | tr -d '\r\n'
}

printf 'header = "Expect:"\n' >"$cfg_file"
printf 'header = "X-BCN-Token-B64: %s"\n' "$(b64 "$BCN_SESSION_TOKEN")" >>"$cfg_file"
printf 'header = "X-BCN-Agent-ID-B64: %s"\n' "$(b64 "$BCN_AGENT_ID")" >>"$cfg_file"
printf 'header = "X-BCN-Agent-Mode-B64: %s"\n' "$(b64 "$BCN_AGENT_MODE")" >>"$cfg_file"
printf 'header = "X-BCN-CWD-B64: %s"\n' "$(b64 "$PWD")" >>"$cfg_file"

want_stdin=0
if [ "${1:-}" = "message" ] && [ "${2:-}" = "send" ]; then
  want_stdin=1
fi
for arg in "$@"; do
  case "$arg" in
    -h|--help|--send-draft|--send-draft=true|--send-draft=1)
      want_stdin=0
      ;;
  esac
  printf 'header = "X-BCN-Arg-B64: %s"\n' "$(b64 "$arg")" >>"$cfg_file"
done

case "$BCN_IPC_ENDPOINT" in
  unix://*)
    sock="${BCN_IPC_ENDPOINT#unix://}"
    set -- --unix-socket "$sock" "http://localhost/bcc"
    ;;
  tcp://*)
    addr="${BCN_IPC_ENDPOINT#tcp://}"
    set -- "http://${addr}/bcc"
    ;;
  /*)
    set -- --unix-socket "$BCN_IPC_ENDPOINT" "http://localhost/bcc"
    ;;
  *)
    set -- "http://${BCN_IPC_ENDPOINT}/bcc"
    ;;
esac

if [ "$want_stdin" = "1" ] && [ ! -t 0 ]; then
  curl -sS -X POST -K "$cfg_file" -D "$hdr_file" -o "$body_file" --data-binary @- "$@"
else
  curl -sS -X POST -K "$cfg_file" -D "$hdr_file" -o "$body_file" --data-binary "" "$@"
fi

exit_code=$(tr -d '\r' <"$hdr_file" | awk -F': *' 'tolower($1)=="x-bcn-exit-code"{print $2; exit}')
stream=$(tr -d '\r' <"$hdr_file" | awk -F': *' 'tolower($1)=="x-bcn-stream"{print tolower($2); exit}')

if [ -z "$exit_code" ]; then
  cat "$body_file" >&2
  exit 1
fi
if [ "$stream" = "stderr" ]; then
  cat "$body_file" >&2
else
  cat "$body_file"
fi
exit "$exit_code"
`

const windowsBCCCmdScript = "@echo off\r\nchcp 65001 >NUL 2>NUL\r\npowershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"%~dp0bcc.ps1\" %*\r\nexit /b %ERRORLEVEL%\r\n"

const windowsBCCPowerShellBody = `$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = $utf8NoBom
$OutputEncoding = $utf8NoBom
if ([string]::IsNullOrWhiteSpace($env:BCN_IPC_ENDPOINT)) {
    [Console]::Error.WriteLine("Error: BCN_IPC_ENDPOINT is not set` + "`n" + `Code: IPC_NOT_CONFIGURED")
    exit 1
}
if ([string]::IsNullOrWhiteSpace($env:BCN_SESSION_TOKEN)) {
    [Console]::Error.WriteLine("Error: BCN_SESSION_TOKEN is not set` + "`n" + `Code: SESSION_REQUIRED")
    exit 1
}
$endpoint = $env:BCN_IPC_ENDPOINT.Trim()
if ($endpoint.StartsWith("tcp://")) {
    $endpoint = $endpoint.Substring(6)
} elseif ($endpoint.StartsWith("http://")) {
    $endpoint = $endpoint.Substring(7)
}
$uri = "http://" + $endpoint + "/bcc"

Add-Type -AssemblyName System.Net.Http
$utf8 = [System.Text.Encoding]::UTF8
$client = New-Object System.Net.Http.HttpClient
$client.Timeout = [System.Threading.Timeout]::InfiniteTimeSpan
try {
    $req = New-Object System.Net.Http.HttpRequestMessage([System.Net.Http.HttpMethod]::Post, $uri)
    $req.Headers.TryAddWithoutValidation("X-BCN-Token-B64", [Convert]::ToBase64String($utf8.GetBytes($env:BCN_SESSION_TOKEN))) | Out-Null
    $req.Headers.TryAddWithoutValidation("X-BCN-Agent-ID-B64", [Convert]::ToBase64String($utf8.GetBytes($env:BCN_AGENT_ID))) | Out-Null
    $req.Headers.TryAddWithoutValidation("X-BCN-Agent-Mode-B64", [Convert]::ToBase64String($utf8.GetBytes($env:BCN_AGENT_MODE))) | Out-Null
    $req.Headers.TryAddWithoutValidation("X-BCN-CWD-B64", [Convert]::ToBase64String($utf8.GetBytes((Get-Location).Path))) | Out-Null

    $wantStdin = ($args.Count -ge 2 -and $args[0] -eq "message" -and $args[1] -eq "send")
    foreach ($a in $args) {
        if ($a -eq "-h" -or $a -eq "--help" -or $a -eq "--send-draft" -or $a -eq "--send-draft=true" -or $a -eq "--send-draft=1") {
            $wantStdin = $false
        }
        $req.Headers.TryAddWithoutValidation("X-BCN-Arg-B64", [Convert]::ToBase64String($utf8.GetBytes([string]$a))) | Out-Null
    }

    $bodyBytes = [byte[]]@()
    if ($wantStdin -and [Console]::IsInputRedirected) {
        $inStream = [Console]::OpenStandardInput()
        $ms = New-Object System.IO.MemoryStream
        $inStream.CopyTo($ms)
        $bodyBytes = $ms.ToArray()
    }
    $req.Content = New-Object System.Net.Http.ByteArrayContent(,$bodyBytes)

    $resp = $client.SendAsync($req).GetAwaiter().GetResult()
    $respBytes = $resp.Content.ReadAsByteArrayAsync().GetAwaiter().GetResult()

    $exitCodeStr = ""
    $vals = $null
    if ($resp.Headers.TryGetValues("X-BCN-Exit-Code", [ref]$vals)) {
        $exitCodeStr = ($vals | Select-Object -First 1)
    }
    $streamName = "stdout"
    $svals = $null
    if ($resp.Headers.TryGetValues("X-BCN-Stream", [ref]$svals)) {
        $streamName = ($svals | Select-Object -First 1).ToLowerInvariant()
    }

    if ([string]::IsNullOrWhiteSpace($exitCodeStr)) {
        if ($respBytes.Length -gt 0) {
            $errStream = [Console]::OpenStandardError()
            $errStream.Write($respBytes, 0, $respBytes.Length)
            $errStream.Flush()
        }
        exit 1
    }

    if ($streamName -eq "stderr") {
        $outStream = [Console]::OpenStandardError()
    } else {
        $outStream = [Console]::OpenStandardOutput()
    }
    if ($respBytes.Length -gt 0) {
        $outStream.Write($respBytes, 0, $respBytes.Length)
        $outStream.Flush()
    }
    exit ([int]$exitCodeStr)
} finally {
    $client.Dispose()
}
`

func shQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func psBase64UTF8Expr(s string) string {
	enc := base64.StdEncoding.EncodeToString([]byte(s))
	return fmt.Sprintf("[System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('%s'))", enc)
}

// installAgentBCCWrapper installs a per-agent, workspace-owned bcc launcher at
// <workspace>/.bcn/bin/bcc (or bcc.cmd + bcc.ps1 on Windows) bound to agentID and mode,
// matching 0.3 contrib/agent/src/bazaar_contrib_agent/wrapper.py.
func installAgentBCCWrapper(agentID, mode, workspaceDir string) (string, error) {
	binDir := filepath.Join(workspaceDir, ".bcn", "bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		return "", err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(binDir, 0o700); err != nil {
			return "", err
		}
	}

	if runtime.GOOS == "windows" {
		cmdPath := filepath.Join(binDir, "bcc.cmd")
		ps1Path := filepath.Join(binDir, "bcc.ps1")
		if err := removeAgentBCCWrapper(cmdPath); err != nil {
			return "", err
		}
		ps1Script := fmt.Sprintf(
			"\xef\xbb\xbf$ErrorActionPreference = 'Stop'\r\n$env:BCN_AGENT_ID = %s\r\n$env:BCN_AGENT_MODE = %s\r\n%s",
			psBase64UTF8Expr(agentID),
			psBase64UTF8Expr(mode),
			windowsBCCPowerShellBody,
		)
		if err := os.WriteFile(ps1Path, []byte(ps1Script), 0o700); err != nil {
			_ = removeAgentBCCWrapper(cmdPath)
			return "", err
		}
		if err := os.WriteFile(cmdPath, []byte(windowsBCCCmdScript), 0o700); err != nil {
			_ = removeAgentBCCWrapper(cmdPath)
			return "", err
		}
		return cmdPath, nil
	}

	cmdPath := filepath.Join(binDir, "bcc")
	if err := removeAgentBCCWrapper(cmdPath); err != nil {
		return "", err
	}
	unixScript := fmt.Sprintf(
		"#!/bin/sh\nset -eu\nexport BCN_AGENT_ID=%s\nexport BCN_AGENT_MODE=%s\n%s",
		shQuote(agentID),
		shQuote(mode),
		unixBCCShimBody,
	)
	if err := os.WriteFile(cmdPath, []byte(unixScript), 0o700); err != nil {
		_ = removeAgentBCCWrapper(cmdPath)
		return "", err
	}
	if err := os.Chmod(cmdPath, 0o700); err != nil {
		_ = removeAgentBCCWrapper(cmdPath)
		return "", err
	}
	return cmdPath, nil
}

// removeAgentBCCWrapper removes an agent's workspace-owned bcc launcher (and companion bcc.ps1
// on Windows), matching 0.3 wrapper.remove (ignoring only os.ErrNotExist).
func removeAgentBCCWrapper(command string) error {
	cmdPath := strings.TrimSpace(command)
	if cmdPath == "" {
		return nil
	}
	paths := []string{cmdPath}
	if strings.HasSuffix(strings.ToLower(cmdPath), ".cmd") {
		paths = append(paths, strings.TrimSuffix(cmdPath, filepath.Ext(cmdPath))+".ps1")
	}
	var firstErr error
	for _, p := range paths {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
