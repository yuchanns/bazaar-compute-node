// Package ipc is the node's local endpoint: newline-delimited JSON calls
// multiplexed on a Unix socket or Windows named pipe, served by the .ipc service.
package ipc

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
)

// Request is a local RPC call request naming a service and method.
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

// Route names the service and command a request reaches.
type Route func(r Request) (target string, args []any)

// Handler answers the requests to one service in Go; .ipc runs each in its own
// goroutine.
type Handler func(ctx context.Context, r Request) (any, error)

// Invoke calls any service served by the .ipc server (remotes first, then routed Lua services).
type Invoke func(ctx context.Context, service, method string, args ...any) (any, error)
