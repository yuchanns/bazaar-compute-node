// Package hostio is .io: the blocking I/O plugin instances ask the node for, each
// checked against the instance's grant. A handle belongs to the instance that opened
// it and closes when that instance's service exits.
package hostio

import (
	"context"
	"errors"
	"sync"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const ServiceName = "bcn_io"

// PType is the protocol .io sends events about a handle on: (id, kind, values...).
const PType = 14

// CoreModule tells bcn.io which protocol its events come on.
const CoreModule = "bcn.io.core"

// Contrib provides .io.
func Contrib() *contrib.Contrib {
	return contrib.New("io",
		contrib.WithService(ServiceName, func() runtime.ServiceHandler {
			return &service{
				owners:  map[uint32]map[int64]func(){},
				procs:   map[int64]*proc{},
				sockets: map[int64]*socket{},
				streams: map[int64]*stream{},
				writers: map[int64]*attachmentWriter{},
				clients: map[uint32]*ownerClient{},
			}
		}),
		contrib.WithPreload(CoreModule, func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
			module, err := lualib.Namespace(s, map[string]any{"protocol": moelua.Int(PType)})
			return []moelua.Value{module}, err
		}),
	)
}

type service struct {
	node   *runtime.Node
	handle uint32
	owners map[uint32]map[int64]func()
	// inspected are the files attachments.inspect looked at, by stamp
	inspected sync.Map
	procs     map[int64]*proc
	sockets   map[int64]*socket
	streams   map[int64]*stream
	writers   map[int64]*attachmentWriter
	clients   map[uint32]*ownerClient
	cleanupWG sync.WaitGroup
	next      int64
}

// caller is the instance a request came from.
type caller struct {
	plugin.Instance
	grant  plugin.Grant
	source uint32
}

// own and forget are pushed by the goroutines doing I/O, so the owner table is only
// touched in Dispatch.
type own struct {
	owner uint32
	id    int64
	close func()
}

type forget struct {
	owner uint32
	id    int64
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.node, s.handle = actor.Node(), actor.Handle()
	reg, ok := plugin.From(s.node)
	if !ok {
		return errors.New("io: .plugins is not running")
	}
	// .plugins tells us of every service that exits, so an instance's handles close with it
	reg.ForwardExits(s.handle)
	s.node.Command(actor, "REG", ".io")
	return nil
}

func (s *service) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	switch m := msg.Payload.(type) {
	case own:
		if handles, ok := s.owners[m.owner]; ok {
			handles[m.id] = m.close
		} else {
			// the owner exited while the handle was opening
			m.close()
		}
		return nil
	case forget:
		delete(s.owners[m.owner], m.id)
		return nil
	case opened:
		s.opened(m)
		return nil
	case streamOpened:
		s.streamOpened(m)
		return nil
	case inspectedReady:
		s.recordStamp(m)
		return nil
	case expireStamp:
		if cleanup, ok := s.owners[m.owner][m.stamp]; ok {
			delete(s.owners[m.owner], m.stamp)
			cleanup()
		}
		return nil
	case gone:
		delete(s.procs, m.id)
		delete(s.sockets, m.id)
		delete(s.streams, m.id)
		return nil
	}
	if msg.Type == runtime.PTypeClient && msg.Payload == nil {
		s.exited(msg.Source)
		return nil
	}
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		s.reply(msg.Source, msg.Session, nil, codef(CodeInvalidArgument, "io: malformed request"))
		return nil
	}
	reg, _ := plugin.From(s.node)
	instance, grant, ok := reg.Running(msg.Source)
	if !ok {
		s.reply(msg.Source, msg.Session, nil, codef(CodeGrantDenied, "io: only plugin instances use .io"))
		return nil
	}
	c := caller{instance, grant, msg.Source}
	if _, ok := s.owners[c.source]; !ok {
		s.owners[c.source] = map[int64]func(){}
	}
	op, _ := args[0].(string)
	run, ok := ops[op]
	if !ok {
		s.reply(msg.Source, msg.Session, nil, codef(CodeInvalidArgument, "io: unknown operation %q", op))
		return nil
	}
	run(s, c, msg.Session, args[1:])
	return nil
}

var ops map[string]func(s *service, c caller, session int32, args []any)

func init() {
	ops = map[string]func(*service, caller, int32, []any){
		"process.spawn":          (*service).spawn,
		"process.run":            (*service).runProcess,
		"process.write":          (*service).write,
		"process.close_stdin":    (*service).closeStdin,
		"process.kill":           (*service).kill,
		"http.request":           (*service).request,
		"websocket.connect":      (*service).connect,
		"websocket.send":         (*service).wsSend,
		"tcp.connect":            (*service).tcpConnect,
		"tcp.write":              (*service).tcpWrite,
		"close":                  (*service).closeHandle,
		"fs.read":                (*service).read,
		"fs.list":                (*service).list,
		"attachments.read_chunk": (*service).readChunk,
		"fs.stat":                (*service).stat,
		"fs.watch":               (*service).watch,
		"attachments.download":   (*service).download,
		"attachments.upload":     (*service).upload,
		"attachments.create":     (*service).createAttachment,
		"attachments.write":      (*service).writeAttachment,
		"attachments.commit":     (*service).commitAttachment,
		"attachments.thumbnail":  (*service).thumbnail,
		"attachments.inspect":    (*service).inspect,
	}
}

func (s *service) exited(source uint32) {
	delete(s.clients, source)
	handles, ok := s.owners[source]
	if !ok {
		return
	}
	delete(s.owners, source)
	for _, close := range handles {
		close()
	}
}

// open registers a handle of c's that close releases, returning its id.
func (s *service) open(c caller, close func()) int64 {
	s.next++
	s.owners[c.source][s.next] = close
	return s.next
}

func (s *service) id() int64 {
	s.next++
	return s.next
}

// async runs fn in its own goroutine, canceled if c exits first, and answers with
// what it returns.
func (s *service) async(c caller, session int32, timeoutMs int64, fn func(ctx context.Context) ([]any, error)) {
	ctx, cancel := context.WithCancel(context.Background())
	id := s.open(c, cancel)
	go func() {
		defer s.push(forget{c.source, id})
		defer cancel()
		run := ctx
		if timeoutMs != 0 {
			dur, err := timeoutDuration(timeoutMs)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, dur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			run = bounded
		}
		out, err := fn(run)
		if cause := context.Cause(run); err != nil && errors.Is(cause, context.DeadlineExceeded) {
			err = codef(CodeTimeout, "io: timed out after %dms", timeoutMs)
		}
		s.reply(c.source, session, out, err)
	}()
}

func (s *service) push(payload any) {
	s.node.PushTypedMessage(s.handle, runtime.Message{Type: runtime.PTypeClient, Payload: payload})
}

// event tells owner something happened on handle id.
func (s *service) event(owner uint32, id int64, kind string, values ...any) {
	data, err := runtime.PackGoValues(append([]any{id, kind}, values...)...)
	if err != nil {
		return
	}
	s.node.Send(nil, s.handle, owner, PType, 0, data)
}

// reply answers a call with ("ok", values...) or ("error", message, code[, opts]);
// code is one of the Code constants.
func (s *service) reply(dest uint32, session int32, out []any, err error) {
	if session == 0 {
		return
	}
	values := append([]any{"ok"}, out...)
	if err != nil {
		code, opts := errorDetail(err)
		if len(opts) > 0 {
			values = []any{"error", err.Error(), code, opts}
		} else {
			values = []any{"error", err.Error(), code}
		}
	}
	data, packErr := runtime.PackGoValues(values...)
	if packErr != nil {
		data, _ = runtime.PackGoValues("error", packErr.Error(), CodeIOFailed)
	}
	s.node.Send(nil, s.handle, dest, runtime.PTypeResponse, session, data)
}

func (s *service) runCleanup(fn func()) {
	s.cleanupWG.Go(fn)
}

func (s *service) Signal(*runtime.Actor, int) {}

func (s *service) Close(*runtime.Actor) {
	for owner := range s.owners {
		s.exited(owner)
	}
	s.cleanupWG.Wait()
}
