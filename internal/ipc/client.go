package ipc

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// Call sends one request to the node on endpoint and waits for its answer; canceling
// ctx sends 0.3's cancel frame.
func Call(ctx context.Context, endpoint string, r Request) (any, error) {
	conn, err := dial(ctx, endpoint)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer conn.Close()
	if r.Args == nil {
		r.Args = []any{}
	}
	id := uuid.NewV7().String()
	if err := writeJSON(conn, frame{Kind: "call", ID: id, Request: &r}); err != nil {
		return nil, err
	}
	answered := make(chan struct{})
	defer close(answered)
	go func() {
		select {
		case <-ctx.Done():
			writeJSON(conn, frame{Kind: "cancel", ID: id})
			conn.Close()
		case <-answered:
		}
	}()
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	for scanner.Scan() {
		var rep reply
		if err := json.Unmarshal(scanner.Bytes(), &rep, lualib.Int64Numbers); err != nil || rep.ID != id {
			continue
		}
		if rep.Response.Kind == "error" {
			return nil, &RemoteError{Type: rep.Response.Type, Message: rep.Response.Message}
		}
		return rep.Response.Value, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, ErrUnavailable
}
