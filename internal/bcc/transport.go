package bcc

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const maxStdinBytes = 64 << 20 // 64 MiB, aligned with IPC scanner buffer

// HTTPHandler serves the Unix pure-script bcc shim over POST /bcc on the IPC socket.
func HTTPHandler(invoke Invoker, version string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/bcc" {
			writeHTTPOutcome(w, http.StatusNotFound, Outcome{
				ExitCode: 1,
				Stderr:   FormatError("unknown IPC HTTP endpoint", "COMMAND_FAILED", false, "") + "\n",
			})
			return
		}
		decodePrefixed := func(raw string) (string, error) {
			if raw == "" {
				return "", nil
			}
			b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
			if err != nil {
				return "", err
			}
			// Unix wrapper prefixes every value with 'x' so empty strings stay non-empty headers.
			if len(b) > 0 && b[0] == 'x' {
				b = b[1:]
			}
			return string(b), nil
		}

		cwd, err := decodePrefixed(r.Header.Get("X-BCN-CWD-B64"))
		if err != nil {
			writeHTTPOutcome(w, http.StatusBadRequest, Outcome{ExitCode: 2, Stderr: "Error: invalid X-BCN-CWD-B64 header\n"})
			return
		}
		envHeaders := []struct {
			header string
			name   string
		}{
			{"X-BCN-Env-Agent-Id-B64", "BCN_AGENT_ID"},
			{"X-BCN-Env-Agent-Mode-B64", "BCN_AGENT_MODE"},
			{"X-BCN-Env-Actor-Id-B64", "BCN_ACTOR_ID"},
			{"X-BCN-Env-Runtime-Session-Id-B64", "BCN_RUNTIME_SESSION_ID"},
			{"X-BCN-Env-Command-Capability-B64", "BCN_COMMAND_CAPABILITY"},
			{"X-BCN-Env-Endpoint-B64", "BCN_ENDPOINT"},
			{"X-BCN-Env-Tz-B64", "TZ"},
		}
		env := make(map[string]string, len(envHeaders))
		for _, h := range envHeaders {
			val, decErr := decodePrefixed(r.Header.Get(h.header))
			if decErr != nil {
				writeHTTPOutcome(w, http.StatusBadRequest, Outcome{ExitCode: 2, Stderr: "Error: invalid " + h.header + " header\n"})
				return
			}
			if val != "" {
				env[h.name] = val
			}
		}
		rawArgs := r.Header.Values("X-BCN-Arg-B64")
		args := make([]string, 0, len(rawArgs))
		for _, raw := range rawArgs {
			val, decErr := decodePrefixed(raw)
			if decErr != nil {
				writeHTTPOutcome(w, http.StatusBadRequest, Outcome{ExitCode: 2, Stderr: "Error: invalid X-BCN-Arg-B64 header\n"})
				return
			}
			args = append(args, val)
		}
		stdinBytes, err := io.ReadAll(io.LimitReader(r.Body, maxStdinBytes+1))
		if err != nil {
			writeHTTPOutcome(w, http.StatusBadRequest, Outcome{ExitCode: 1, Stderr: fmt.Sprintf("Error: read stdin: %v\n", err)})
			return
		}
		if len(stdinBytes) > maxStdinBytes {
			writeHTTPOutcome(w, http.StatusRequestEntityTooLarge, Outcome{
				ExitCode: 1,
				Stderr:   FormatError("message body exceeds maximum IPC size", "INVALID_COMMAND", false, "") + "\n",
			})
			return
		}
		outcome := Run(r.Context(), Invocation{
			Args:    args,
			CWD:     cwd,
			Stdin:   stdinBytes,
			Env:     env,
			Version: version,
		}, invoke)
		writeHTTPOutcome(w, http.StatusOK, outcome)
	})
}

func writeHTTPOutcome(w http.ResponseWriter, status int, outcome Outcome) {
	stream := "stdout"
	body := outcome.Stdout
	if outcome.Stderr != "" && (outcome.ExitCode != 0 || outcome.Stdout == "") {
		stream = "stderr"
		body = outcome.Stderr
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-BCN-Exit-Code", strconv.Itoa(outcome.ExitCode))
	w.Header().Set("X-BCN-Stream", stream)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// HandleRemote answers NDJSON service "bcc" calls (method "run"), used by the
// Windows PowerShell shim over the IPC named pipe.
func HandleRemote(ctx context.Context, method string, args []any, invoke Invoker, version string) (any, error) {
	if method != "run" {
		return nil, fmt.Errorf("remote member is not exposed: bcc.%s", method)
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("bcc.run requires a payload")
	}
	payload := mapVal(args[0])
	if payload == nil {
		return nil, fmt.Errorf("bcc.run payload must be an object")
	}
	var cmdArgs []string
	switch raw := payload["args_b64"].(type) {
	case []any:
		for _, item := range raw {
			b, err := base64.StdEncoding.DecodeString(strVal(item))
			if err != nil {
				return nil, fmt.Errorf("invalid args_b64: %w", err)
			}
			cmdArgs = append(cmdArgs, string(b))
		}
	case string:
		// PowerShell 5.1 can unwrap a 1-element array in ConvertTo-Json.
		if raw != "" {
			b, err := base64.StdEncoding.DecodeString(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid args_b64: %w", err)
			}
			cmdArgs = append(cmdArgs, string(b))
		}
	}
	if len(cmdArgs) == 0 {
		if plainArgs := listVal(payload["args"]); len(plainArgs) > 0 {
			for _, item := range plainArgs {
				cmdArgs = append(cmdArgs, strVal(item))
			}
		}
	}
	var stdinBytes []byte
	if sb64 := strVal(payload["stdin_b64"]); sb64 != "" {
		dec, err := base64.StdEncoding.DecodeString(sb64)
		if err != nil {
			return nil, fmt.Errorf("invalid stdin_b64: %w", err)
		}
		stdinBytes = dec
	}
	env := map[string]string{}
	if envMap := mapVal(payload["env"]); envMap != nil {
		for k, v := range envMap {
			if s := strVal(v); s != "" {
				env[k] = s
			}
		}
	}
	outcome := Run(ctx, Invocation{
		Args:    cmdArgs,
		CWD:     strVal(payload["cwd"]),
		Stdin:   stdinBytes,
		Env:     env,
		Version: version,
	}, invoke)
	return map[string]any{
		"exit_code":  outcome.ExitCode,
		"stdout_b64": base64.StdEncoding.EncodeToString([]byte(outcome.Stdout)),
		"stderr_b64": base64.StdEncoding.EncodeToString([]byte(outcome.Stderr)),
	}, nil
}
