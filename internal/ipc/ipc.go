// Package ipc is the node's local endpoint: 0.3's sidecar protocol, newline-delimited
// JSON calls multiplexed on a Unix socket, served by the .ipc service.
package ipc

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
)

// Request is 0.3's call request: a method of a named service.
type Request struct {
	Service string         `json:"service"`
	Method  string         `json:"method"`
	Args    []any          `json:"args"`
	Kwargs  map[string]any `json:"kwargs,omitempty"`
}

// frame is what a client sends: a call or the cancel of one.
type frame struct {
	Kind    string   `json:"kind"`
	ID      string   `json:"id"`
	Request *Request `json:"request,omitempty"`
}

// Response is a result value or a failure.
type Response struct {
	Kind    string `json:"kind"`
	Value   any    `json:"value"`
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
}

type reply struct {
	ID       string   `json:"id"`
	Response Response `json:"response"`
}

// RemoteError is a failure the node returned.
type RemoteError struct {
	Type, Message string
}

func (e *RemoteError) Error() string { return e.Message }

// ErrUnavailable means no node answers on the socket.
var ErrUnavailable = errors.New("ipc: the node is not running")

func writeJSON(w io.Writer, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("ipc: %w", err)
	}
	_, err = w.Write(append(data, '\n'))
	return err
}

func writeReply(w io.Writer, r reply) error {
	data, err := json.Marshal(r)
	if err != nil {
		data, err = json.Marshal(reply{
			ID: r.ID,
			Response: Response{
				Kind:    "error",
				Type:    "ValueError",
				Message: "ipc: failed to encode response: " + err.Error(),
			},
		})
		if err != nil {
			return fmt.Errorf("ipc: %w", err)
		}
	}
	_, err = w.Write(append(data, '\n'))
	return err
}

// unmarshalJSON decodes a single JSON value while keeping numbers as json.Number so
// integer values survive IPC decoding without float64 conversion or precision loss.
func unmarshalJSON(data []byte, dst any) error {
	dec := stdjson.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("ipc: unexpected trailing data")
	}
	return nil
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case stdjson.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONNumbers(item)
		}
		return x
	case map[string]any:
		for k, item := range x {
			x[k] = normalizeJSONNumbers(item)
		}
		return x
	}
	return v
}

// Route names the service and command a request reaches.
type Route func(r Request) (target string, args []any)

// Handler answers the requests to one service in Go; .ipc runs each in its own
// goroutine.
type Handler func(ctx context.Context, r Request) (any, error)

// Invoke calls any service served by the .ipc server (remotes first, then routed Lua services).
type Invoke func(ctx context.Context, service, method string, args ...any) (any, error)
