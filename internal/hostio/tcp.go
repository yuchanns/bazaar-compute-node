package hostio

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// dialGranted resolves address and dials the first resolved endpoint c's grant
// allows, so a public name that resolves to a private address is still refused.
func dialGranted(ctx context.Context, c caller, dialer *net.Dialer, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	var refused error
	for _, addr := range addrs {
		endpoint := plugin.Endpoint{Host: host, Addr: netip.AddrPortFrom(addr.Unmap(), parsePort(port))}
		if c.grant != nil {
			if err := c.grant.Dial(endpoint); err != nil {
				refused = coded(CodeGrantDenied, err)
				continue
			}
		}
		conn, err := dialer.DialContext(ctx, network, endpoint.Addr.String())
		if err == nil {
			return conn, nil
		}
		refused = err
	}
	if refused == nil {
		refused = codef(CodeTransport, "io: %s resolved to nothing", host)
	}
	return nil, refused
}

// stream is an open TCP connection; what it reads arrives as data events, the last
// with no data.
type stream struct {
	conn  net.Conn
	write sync.Mutex
}

type streamOpened struct {
	c       caller
	session int32
	stream  *stream
}

// tcpConnect(address[, {timeout_ms}]) dials host:port and answers the connection id.
// timeout_ms bounds resolving and connecting.
func (s *service) tcpConnect(c caller, session int32, args []any) {
	address := arg[string](args, 0)
	timeout, dur, err := optTimeout(arg[table](args, 1), "timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	pendingID := s.open(c, cancel)
	go func() {
		defer s.push(forget{c.source, pendingID})
		defer cancel()
		dialCtx := ctx
		if dur > 0 {
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, dur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			dialCtx = bounded
		}
		conn, err := dialGranted(dialCtx, c, &net.Dialer{}, "tcp", address)
		if err != nil {
			if errors.Is(context.Cause(dialCtx), context.DeadlineExceeded) {
				err = codef(CodeTimeout, "io: timed out after %dms", timeout)
			} else {
				err = transportError(err)
			}
			s.reply(c.source, session, nil, err)
			return
		}
		s.push(streamOpened{c: c, session: session, stream: &stream{conn: conn}})
	}()
}

// streamOpened registers a connection before it reads, so its id is known first.
func (s *service) streamOpened(o streamOpened) {
	if _, ok := s.owners[o.c.source]; !ok {
		_ = o.stream.conn.Close()
		return
	}
	id := s.open(o.c, func() { _ = o.stream.conn.Close() })
	s.streams[id] = o.stream
	s.reply(o.c.source, o.session, []any{id}, nil)
	go func() {
		defer o.stream.conn.Close()
		buf := make([]byte, 32*1024) // io.Copy's buffer size
		for {
			n, err := o.stream.conn.Read(buf)
			if n > 0 {
				s.event(o.c.source, id, "data", string(buf[:n]))
			}
			if err != nil {
				reason := "eof"
				if errors.Is(err, net.ErrClosed) {
					reason = "closed"
				} else if !errors.Is(err, io.EOF) {
					reason = err.Error()
				}
				s.push(forget{o.c.source, id})
				s.push(gone{id})
				s.event(o.c.source, id, "data", nil, reason)
				return
			}
		}
	}()
}

// tcpWrite(id, data[, timeout_ms]) writes all of data; writes on one connection
// are serialized.
func (s *service) tcpWrite(c caller, session int32, args []any) {
	id := arg[int64](args, 0)
	st, ok := s.streams[id]
	if _, mine := s.owners[c.source][id]; !ok || !mine {
		s.reply(c.source, session, nil, codef(CodeNotFound, "io: no tcp connection %d", id))
		return
	}
	data := arg[string](args, 1)
	timeoutMs := arg[int64](args, 2)
	dur, err := timeoutDuration(timeoutMs)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	go func() {
		st.write.Lock()
		defer st.write.Unlock()
		var deadline time.Time
		if dur > 0 {
			deadline = time.Now().Add(dur)
		}
		_ = st.conn.SetWriteDeadline(deadline)
		_, err := io.WriteString(st.conn, data)
		switch {
		case err == nil:
		case errors.Is(err, os.ErrDeadlineExceeded):
			err = codef(CodeTimeout, "io: timed out after %dms", timeoutMs)
		case errors.Is(err, net.ErrClosed):
			err = coded(CodeClosed, err)
		default:
			err = transportError(err)
		}
		s.reply(c.source, session, nil, err)
	}()
}
