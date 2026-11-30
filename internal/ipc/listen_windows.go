//go:build windows

package ipc

import (
	"context"
	"net"

	"github.com/Microsoft/go-winio"
)

// Endpoint is the node's named pipe for home, as 0.3's sidecar-windows names it.
func Endpoint(home string) string { return pipeName(home) }

// listen creates the pipe's first instance, which another node cannot take while this
// one serves; remote clients are rejected and the default security applies, as in 0.3.
func listen(endpoint string) (net.Listener, error) {
	return winio.ListenPipe(endpoint, &winio.PipeConfig{MessageMode: true})
}

func dial(ctx context.Context, endpoint string) (net.Conn, error) {
	return winio.DialPipeContext(ctx, endpoint)
}
