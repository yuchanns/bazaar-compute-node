package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	processMetaName               = "__bazaar_process"
	defaultMaxProcessLineBytes    = 16 << 20 // 16 MiB
	defaultProcessExecTimeout     = 60 * time.Second
	maxProcessExecTimeout         = 10 * time.Minute
	defaultProcessExecOutputBytes = 4 << 20  // 4 MiB
	hardMaxProcessExecOutputBytes = 16 << 20 // 16 MiB
)

// ProcessManager enforces argv-only subprocess execution and cross-platform process-tree teardown.
type ProcessManager struct {
	loop          *luatask.Loop
	base          context.Context
	wheel         atomic.Pointer[timerwheel.Wheel]
	pluginID      string
	pluginKind    string
	instanceID    string
	checker       AccessChecker
	allowedExec   []string
	execOverrides map[string]string
	workspaceDir  string

	mu     sync.Mutex
	procs  map[*managedProcess]struct{}
	closed bool
}

const maxBufferedPipeBytes = 256 << 10 // 256 KiB default backpressure ceiling unless a reader needs more

type utf8PipeStream struct {
	mu        sync.Mutex
	dataCond  *sync.Cond
	spaceCond *sync.Cond
	file      *os.File
	buf       []byte
	wantMore  int
	eof       bool
	closed    bool

	readMu     sync.Mutex
	readActive bool
	readCtx    context.Context
	readDone   chan struct{}
}

func newUTF8PipeStream(f *os.File) *utf8PipeStream {
	if f == nil {
		return nil
	}
	s := &utf8PipeStream{file: f}
	s.dataCond = sync.NewCond(&s.mu)
	s.spaceCond = sync.NewCond(&s.mu)
	go s.pump(f)
	return s
}

func (s *utf8PipeStream) pump(f *os.File) {
	tmp := make([]byte, 16<<10)
	for {
		s.mu.Lock()
		for !s.closed && len(s.buf) >= maxBufferedPipeBytes && s.wantMore == 0 {
			s.spaceCond.Wait()
		}
		if s.closed {
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()

		n, err := f.Read(tmp)
		s.mu.Lock()
		if n > 0 {
			s.buf = append(s.buf, tmp[:n]...)
			s.dataCond.Broadcast()
		}
		if err != nil {
			s.eof = true
			s.dataCond.Broadcast()
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
	}
}

func (s *utf8PipeStream) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	f := s.file
	s.file = nil
	s.closed = true
	s.dataCond.Broadcast()
	s.spaceCond.Broadcast()
	s.mu.Unlock()
	if f != nil {
		_ = f.Close()
	}
}

func (s *utf8PipeStream) compactLocked(consumed int) {
	if consumed <= 0 {
		return
	}
	rem := len(s.buf) - consumed
	if rem <= 0 {
		if cap(s.buf) > 64<<10 {
			s.buf = nil
		} else {
			s.buf = s.buf[:0]
		}
		return
	}
	copy(s.buf, s.buf[consumed:])
	s.buf = s.buf[:rem]
	if rem == 0 && cap(s.buf) > 64<<10 {
		s.buf = nil
	}
}

// acquireRead acquires exclusive read ownership on s, waiting briefly for a previously
// canceled reader to unwind so the reusable stream does not spuriously reject the next call.
func (s *utf8PipeStream) acquireRead(callCtx context.Context, field string) (chan struct{}, error) {
	if callCtx != nil && callCtx.Err() != nil {
		return nil, callCtx.Err()
	}
	s.readMu.Lock()
	for s.readActive {
		if s.readCtx != nil && s.readCtx.Err() != nil {
			done := s.readDone
			s.readMu.Unlock()
			<-done
			s.readMu.Lock()
			continue
		}
		s.readMu.Unlock()
		return nil, fmt.Errorf("host.process.%s: concurrent read on same stream", field)
	}
	doneCh := make(chan struct{})
	s.readActive = true
	s.readCtx = callCtx
	s.readDone = doneCh
	s.readMu.Unlock()
	return doneCh, nil
}

func (s *utf8PipeStream) releaseRead(doneCh chan struct{}) {
	s.readMu.Lock()
	s.readActive = false
	s.readCtx = nil
	close(doneCh)
	s.readMu.Unlock()
}

// readChunk reads the next non-empty UTF-8-boundary-safe chunk from the pipe,
// returning ("", false, nil) on EOF or ("", false, ctx.Err()) without consuming bytes on cancellation.
func (s *utf8PipeStream) readChunk(ctx context.Context) (string, bool, error) {
	if s == nil {
		return "", false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return "", false, ctx.Err()
	}
	var stopWake func() bool
	if ctx != nil {
		stopWake = context.AfterFunc(ctx, func() {
			s.mu.Lock()
			s.dataCond.Broadcast()
			s.mu.Unlock()
		})
		defer stopWake()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if ctx != nil && ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		if len(s.buf) > 0 {
			complete, rem := splitCompleteUTF8(s.buf)
			if len(complete) > 0 {
				out := string(complete)
				s.compactLocked(len(s.buf) - len(rem))
				s.spaceCond.Signal()
				return out, true, nil
			}
			// Only incomplete trailing UTF-8 bytes are buffered.
			if s.eof || s.closed {
				out := string(s.buf)
				s.buf = nil
				return out, true, nil
			}
			s.wantMore++
			s.spaceCond.Signal()
			s.dataCond.Wait()
			s.wantMore--
			continue
		}
		if s.eof || s.closed {
			return "", false, nil
		}
		s.dataCond.Wait()
	}
}

// readLine reads the next line (stripping trailing \r?\n) bounded by maxBytes,
// returning ("", false, nil) on clean EOF or ("", false, ctx.Err()) without consuming bytes on cancellation.
func (s *utf8PipeStream) readLine(ctx context.Context, maxBytes int) (string, bool, error) {
	if s == nil {
		return "", false, nil
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxProcessLineBytes
	}
	if ctx != nil && ctx.Err() != nil {
		return "", false, ctx.Err()
	}
	var stopWake func() bool
	if ctx != nil {
		stopWake = context.AfterFunc(ctx, func() {
			s.mu.Lock()
			s.dataCond.Broadcast()
			s.mu.Unlock()
		})
		defer stopWake()
	}

	s.mu.Lock()
	for {
		if ctx != nil && ctx.Err() != nil {
			s.mu.Unlock()
			return "", false, ctx.Err()
		}
		if idx := bytes.IndexByte(s.buf, '\n'); idx >= 0 {
			if idx+1 > maxBytes {
				s.mu.Unlock()
				s.Close()
				return "", false, fmt.Errorf("line exceeds %d byte limit", maxBytes)
			}
			line := stripTrailingCR(s.buf[:idx])
			s.compactLocked(idx + 1)
			s.spaceCond.Signal()
			s.mu.Unlock()
			return line, true, nil
		}
		if len(s.buf) > maxBytes {
			s.mu.Unlock()
			s.Close()
			return "", false, fmt.Errorf("line exceeds %d byte limit", maxBytes)
		}
		if s.eof || s.closed {
			if len(s.buf) > 0 {
				line := stripTrailingCR(s.buf)
				s.buf = nil
				s.mu.Unlock()
				return line, true, nil
			}
			s.mu.Unlock()
			return "", false, nil
		}
		s.wantMore++
		s.spaceCond.Signal()
		s.dataCond.Wait()
		s.wantMore--
	}
}

func stripTrailingCR(b []byte) string {
	if len(b) > 0 && b[len(b)-1] == '\r' {
		b = b[:len(b)-1]
	}
	return string(b)
}

type managedProcess struct {
	mgr           *ProcessManager
	cmd           *exec.Cmd
	pid           int
	stdin         *os.File
	stdinM        sync.Mutex
	stdinWriteSem chan struct{}
	stdout        *utf8PipeStream
	stderr        *utf8PipeStream
	tree          *processTreeHandle

	done chan struct{}
	exit atomic.Pointer[processExitInfo]
}

type processExitInfo struct {
	Code   int    `json:"code"`
	Signal string `json:"signal,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (info *processExitInfo) MarshalLua(s *moelua.State) (moelua.Value, error) {
	if info == nil {
		return moelua.Nil(), nil
	}
	tbl, err := s.TryNewTable(0, 3)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	if err := tbl.SetString("code", moelua.Int(int64(info.Code))); err != nil {
		return moelua.Nil(), err
	}
	if info.Signal != "" {
		sv, err := s.TryString(info.Signal)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString("signal", sv); err != nil {
			return moelua.Nil(), err
		}
	}
	if info.Error != "" {
		ev, err := s.TryString(info.Error)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString("error", ev); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

// NewProcessManager constructs a ProcessManager scoped to the plugin's approved exec list and workspace.
func NewProcessManager(loop *luatask.Loop, ctx context.Context, policy Policy) *ProcessManager {
	if ctx == nil {
		ctx = context.Background()
	}
	overrides := make(map[string]string, len(policy.ExecOverrides))
	maps.Copy(overrides, policy.ExecOverrides)
	return &ProcessManager{
		loop:          loop,
		base:          ctx,
		pluginID:      policy.PluginID,
		pluginKind:    policy.Kind,
		instanceID:    policy.InstanceID,
		checker:       policy.Checker,
		allowedExec:   slices.Clone(policy.AllowedExec),
		execOverrides: overrides,
		workspaceDir:  policy.WorkspaceDir,
		procs:         make(map[*managedProcess]struct{}),
	}
}

// SetTimerWheel configures the shared hierarchical TimerWheel used for exec timeouts.
func (m *ProcessManager) SetTimerWheel(wheel *timerwheel.Wheel) {
	m.wheel.Store(wheel)
}

// RegisterModule registers the lazy "bazaar.process" module into package.preload.
func (m *ProcessManager) RegisterModule() error {
	return luatask.WrapError(m.loop.State().Preload("bazaar.process", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		if err := m.registerMetatable(s); err != nil {
			return nil, err
		}
		tbl, err := s.TryNewTable(0, 2)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		spawnFn, err := s.TryNewFunc1("bazaar.process.spawn", m.luaSpawn)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := tbl.SetString("spawn", spawnFn); err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := m.loop.SetSimpleAsyncMethod(tbl, "exec", "bazaar.process.exec", m.luaExecStart); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

func (m *ProcessManager) registerMetatable(s *moelua.State) error {
	mt, created, err := s.TryNewMetatable(processMetaName)
	if err != nil {
		return luatask.WrapError(err)
	}
	if !created {
		return nil
	}

	methods, err := s.TryNewTable(0, 10)
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("_methods", methods.Value()); err != nil {
		return luatask.WrapError(err)
	}

	checkProc := func(s *moelua.State, args []moelua.Value, op string) (*managedProcess, error) {
		p, ok := s.CheckUserdata[*managedProcess](luatask.Arg(args, 0), processMetaName)
		if !ok {
			return nil, fmt.Errorf("host.process.%s: expected process handle (use proc:%s(...))", op, op)
		}
		if p == nil {
			return nil, fmt.Errorf("host.process.%s: invalid process handle", op)
		}
		return p, nil
	}

	attachReadChunk := func(field string, streamOf func(*managedProcess) *utf8PipeStream) error {
		return m.loop.SetAsyncMethod(methods, field, "host.process."+field, func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
			p, err := checkProc(s, args, field)
			if err != nil {
				return 0, nil, err
			}
			stream := streamOf(p)
			if stream == nil {
				return 0, nil, nil
			}
			callCtx := p.mgr.loop.CurrentCallContext()
			doneCh, err := stream.acquireRead(callCtx, field)
			if err != nil {
				return 0, nil, err
			}
			opID, resolve := p.mgr.loop.NewAsyncOp()
			go func() {
				released := false
				releaseGuard := func() {
					if !released {
						released = true
						stream.releaseRead(doneCh)
					}
				}
				defer releaseGuard()

				stopBase := context.AfterFunc(p.mgr.base, p.closeStreams)
				defer stopBase()

				chunk, ok, rerr := stream.readChunk(callCtx)
				releaseGuard()
				if rerr != nil {
					luatask.ResolveErr(resolve, rerr)
					return
				}
				if !ok {
					luatask.ResolveNil(resolve)
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return s.TryString(chunk)
				})
			}()
			return opID, nil, nil
		})
	}

	attachReadLine := func(field string, streamOf func(*managedProcess) *utf8PipeStream) error {
		return m.loop.SetAsyncMethod(methods, field, "host.process."+field, func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
			p, err := checkProc(s, args, field)
			if err != nil {
				return 0, nil, err
			}
			maxBytes := defaultMaxProcessLineBytes
			if mv := luatask.Arg(args, 1); !mv.IsNil() {
				n, err := luatask.ArgNumber(args, 1)
				if err != nil || n <= 0 {
					return 0, nil, fmt.Errorf("host.process.%s: maxBytes must be a positive number", field)
				}
				maxBytes = min(int(n), defaultMaxProcessLineBytes)
			}
			stream := streamOf(p)
			if stream == nil {
				return 0, nil, nil
			}
			callCtx := p.mgr.loop.CurrentCallContext()
			doneCh, err := stream.acquireRead(callCtx, field)
			if err != nil {
				return 0, nil, err
			}
			opID, resolve := p.mgr.loop.NewAsyncOp()
			go func() {
				released := false
				releaseGuard := func() {
					if !released {
						released = true
						stream.releaseRead(doneCh)
					}
				}
				defer releaseGuard()

				stopBase := context.AfterFunc(p.mgr.base, p.closeStreams)
				defer stopBase()

				line, ok, rerr := stream.readLine(callCtx, maxBytes)
				releaseGuard()
				if rerr != nil {
					luatask.ResolveErr(resolve, rerr)
					return
				}
				if !ok {
					luatask.ResolveNil(resolve)
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return s.TryString(line)
				})
			}()
			return opID, nil, nil
		})
	}

	if err := attachReadChunk("readStdout", func(p *managedProcess) *utf8PipeStream { return p.stdout }); err != nil {
		return err
	}
	if err := attachReadChunk("readStderr", func(p *managedProcess) *utf8PipeStream { return p.stderr }); err != nil {
		return err
	}
	if err := attachReadLine("readLine", func(p *managedProcess) *utf8PipeStream { return p.stdout }); err != nil {
		return err
	}
	if err := attachReadLine("readStderrLine", func(p *managedProcess) *utf8PipeStream { return p.stderr }); err != nil {
		return err
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "writeStdin", "host.process.writeStdin", func(s *moelua.State, args []moelua.Value) (int64, error) {
		p, err := checkProc(s, args, "writeStdin")
		if err != nil {
			return 0, err
		}
		data, err := luatask.ArgBytes(s, args, 1)
		if err != nil {
			return 0, errors.New("host.process.writeStdin: string payload is required")
		}
		callCtx := p.mgr.loop.CurrentCallContext()
		if callCtx != nil && callCtx.Err() != nil {
			return 0, callCtx.Err()
		}
		opID, resolve := p.mgr.loop.NewAsyncOp()
		go func() {
			if _, err := p.writeStdin(callCtx, data); err != nil {
				luatask.ResolveErr(resolve, err)
				return
			}
			luatask.ResolveNil(resolve)
		}()
		return opID, nil
	}); err != nil {
		return err
	}

	if err := m.loop.SetAsyncMethod(methods, "wait", "host.process.wait", func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
		p, err := checkProc(s, args, "wait")
		if err != nil {
			return 0, nil, err
		}
		// Fast path if process has already exited.
		select {
		case <-p.done:
			info := p.exit.Load()
			v, convErr := luatask.FromGo(s, info)
			return 0, []moelua.Value{v}, convErr
		default:
		}
		callCtx := p.mgr.loop.CurrentCallContext()
		if callCtx != nil && callCtx.Err() != nil {
			return 0, nil, callCtx.Err()
		}
		var callDone <-chan struct{}
		if callCtx != nil {
			callDone = callCtx.Done()
		}
		opID, resolve := p.mgr.loop.NewAsyncOp()
		go func() {
			select {
			case <-p.done:
				info := p.exit.Load()
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return luatask.FromGo(s, info)
				})
			case <-callDone:
				luatask.ResolveErr(resolve, callCtx.Err())
			case <-p.mgr.base.Done():
				luatask.ResolveErr(resolve, p.mgr.base.Err())
			}
		}()
		return opID, nil, nil
	}); err != nil {
		return err
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "hasDetachedChildren", "host.process.hasDetachedChildren", func(s *moelua.State, args []moelua.Value) (int64, error) {
		p, err := checkProc(s, args, "hasDetachedChildren")
		if err != nil {
			return 0, err
		}
		var commands []string
		if arg := luatask.Arg(args, 1); !arg.IsNil() {
			if arg.IsTable() {
				tbl := s.TableOf(arg)
				for i := int64(1); i <= int64(tbl.Len()); i++ {
					if str, ok := s.ToString(tbl.GetInt(i)); ok && strings.TrimSpace(str) != "" {
						commands = append(commands, str)
					}
				}
			}
		}
		callCtx := p.mgr.loop.CurrentCallContext()
		opID, resolve := p.mgr.loop.NewAsyncOp()
		go func() {
			select {
			case <-p.done:
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Bool(false), nil
				})
				return
			default:
			}
			has := hasDetachedChildren(callCtx, p.pid, commands)
			luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
				return moelua.Bool(has), nil
			})
		}()
		return opID, nil
	}); err != nil {
		return err
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "snapshotChildren", "host.process.snapshotChildren", func(s *moelua.State, args []moelua.Value) (int64, error) {
		p, err := checkProc(s, args, "snapshotChildren")
		if err != nil {
			return 0, err
		}
		// 0.3 parity (F105): pre-stop descendant capture runs shielded from caller
		// cancellation so zero-budget/cancelled cleanup still snapshots live children
		// before closing stdin or stopping the root process.
		opID, resolve := p.mgr.loop.NewAsyncOp()
		go func() {
			count := 0
			if p.tree != nil {
				count = p.tree.SnapshotDescendants()
			}
			luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
				return moelua.Int(int64(count)), nil
			})
		}()
		return opID, nil
	}); err != nil {
		return err
	}

	setSync := func(name string, fn moelua.GoFunc1) error {
		v, err := s.TryNewFunc1("host.process."+name, fn)
		if err != nil {
			return luatask.WrapError(err)
		}
		return luatask.WrapError(methods.SetString(name, v))
	}

	if err := setSync("closeStdin", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		p, err := checkProc(s, args, "closeStdin")
		if err != nil {
			return moelua.Nil(), err
		}
		p.closeStdin()
		return moelua.Nil(), nil
	}); err != nil {
		return err
	}
	if err := setSync("signal", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		p, err := checkProc(s, args, "signal")
		if err != nil {
			return moelua.Nil(), err
		}
		// Never signal after the process has already exited and been reaped (prevents PID reuse hazards).
		select {
		case <-p.done:
			return moelua.Nil(), nil
		default:
		}
		sigName, _ := luatask.ArgString(s, args, 1)
		if sigName == "" {
			sigName = "SIGTERM"
		}
		if err := signalProcessTree(p.cmd, p.tree, sigName); err != nil {
			return moelua.Nil(), err
		}
		return moelua.Nil(), nil
	}); err != nil {
		return err
	}
	if err := setSync("kill", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		p, err := checkProc(s, args, "kill")
		if err != nil {
			return moelua.Nil(), err
		}
		select {
		case <-p.done:
			p.closeStreams()
			return moelua.Nil(), nil
		default:
		}
		_ = p.killTree()
		p.closeStreams()
		return moelua.Nil(), nil
	}); err != nil {
		return err
	}

	indexFn, err := s.TryNewFunc1("host.process.__index", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		key, ok := s.ToString(luatask.Arg(args, 1))
		if !ok {
			return moelua.Nil(), nil
		}
		if key == "pid" {
			if p, ok := s.CheckUserdata[*managedProcess](luatask.Arg(args, 0), processMetaName); ok && p != nil {
				return moelua.Int(int64(p.pid)), nil
			}
			return moelua.Nil(), nil
		}
		return methods.GetString(key), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__index", indexFn); err != nil {
		return luatask.WrapError(err)
	}

	closeFn, err := s.TryNewFunc1("host.process.__close", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if p, ok := s.CheckUserdata[*managedProcess](luatask.Arg(args, 0), processMetaName); ok && p != nil {
			_ = p.killTree()
			p.closeStreams()
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__close", closeFn); err != nil {
		return luatask.WrapError(err)
	}

	gcFn, err := s.TryNewFunc1("host.process.__gc", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if p, ok := s.CheckUserdata[*managedProcess](luatask.Arg(args, 0), processMetaName); ok && p != nil {
			p.closeStreams()
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	return luatask.WrapError(mt.SetString("__gc", gcFn))
}

// CloseAll kills all running process trees spawned by this instance and waits for exit.
func (m *ProcessManager) CloseAll() {
	m.mu.Lock()
	m.closed = true
	list := make([]*managedProcess, 0, len(m.procs))
	for p := range m.procs {
		list = append(list, p)
	}
	m.procs = make(map[*managedProcess]struct{})
	m.mu.Unlock()

	for _, p := range list {
		_ = p.killTree()
		p.closeStreams()
		waitTimer := time.NewTimer(5 * time.Second)
		select {
		case <-p.done:
		case <-waitTimer.C:
		}
		waitTimer.Stop()
	}
}

func (m *ProcessManager) resolveCommand(command string) (string, error) {
	cmd := strings.TrimSpace(command)
	if cmd == "" {
		return "", errors.New("host.process.spawn: command is required")
	}
	if strings.ContainsRune(cmd, '\x00') {
		return "", errors.New("host.process.spawn: invalid command")
	}

	if m.checker != nil {
		if err := m.checker(AccessRequest{
			PluginID:   m.pluginID,
			PluginKind: m.pluginKind,
			InstanceID: m.instanceID,
			Action:     AccessExec,
			Target:     cmd,
			Workspace:  m.workspaceDir,
		}); err != nil {
			return "", err
		}
		if override, ok := m.execOverrides[cmd]; ok && strings.TrimSpace(override) != "" {
			return override, nil
		}
		cleanCmd := filepath.Clean(cmd)
		for _, override := range m.execOverrides {
			if strings.TrimSpace(override) != "" && filepath.Clean(override) == cleanCmd {
				return override, nil
			}
		}
		resolved, err := exec.LookPath(cmd)
		if err != nil {
			return "", fmt.Errorf("host.process.spawn: command %q not found in PATH: %w", cmd, err)
		}
		return resolved, nil
	}

	if slices.Contains(m.allowedExec, cmd) {
		if override, ok := m.execOverrides[cmd]; ok && strings.TrimSpace(override) != "" {
			return override, nil
		}
		resolved, err := exec.LookPath(cmd)
		if err != nil {
			return "", fmt.Errorf("host.process.spawn: command %q not found in PATH: %w", cmd, err)
		}
		return resolved, nil
	}

	cleanCmd := filepath.Clean(cmd)
	for name, override := range m.execOverrides {
		if slices.Contains(m.allowedExec, name) && filepath.Clean(override) == cleanCmd {
			return override, nil
		}
	}

	return "", fmt.Errorf("host.process.spawn: command %q is not in approved permissions.exec", cmd)
}

func (m *ProcessManager) resolveCwd(requested string) (string, error) {
	if m.workspaceDir == "" {
		if requested != "" {
			return "", errors.New("host.process.spawn: workspace directory is not configured")
		}
		return "", nil
	}
	guard, err := NewPathGuard(m.workspaceDir, nil)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(requested) == "" {
		return guard.WorkspaceReal(), nil
	}
	resolved, err := guard.Resolve(requested)
	if err != nil {
		return "", fmt.Errorf("host.process.spawn: cwd rejected: %w", err)
	}
	return resolved, nil
}

type processSpawnSpec struct {
	Command        string
	Args           []string
	Cwd            string
	Env            map[string]string
	StdoutMode     string
	StderrMode     string
	StdinData      string
	HasStdinData   bool
	TimeoutMs      int64
	MaxOutputBytes int64
}

func parseProcessSpec(s *moelua.State, optsVal moelua.Value, op string) (processSpawnSpec, error) {
	var spec processSpawnSpec
	if !optsVal.IsTable() {
		return spec, fmt.Errorf("host.process.%s: options table is required", op)
	}
	optsTbl := s.TableOf(optsVal)
	if cv := optsTbl.GetString("command"); cv.IsString() {
		spec.Command, _ = s.ToString(cv)
	}
	if av := optsTbl.GetString("args"); av.IsTable() {
		if raw, err := luatask.ToGo(s, av); err == nil {
			if arr, ok := raw.([]any); ok {
				for _, item := range arr {
					spec.Args = append(spec.Args, fmt.Sprint(item))
				}
			}
		}
	}
	if cw := optsTbl.GetString("cwd"); cw.IsString() {
		spec.Cwd, _ = s.ToString(cw)
	}
	if ev := optsTbl.GetString("env"); ev.IsTable() {
		if raw, err := luatask.ToGo(s, ev); err == nil {
			if mp, ok := raw.(map[string]any); ok {
				spec.Env = make(map[string]string, len(mp))
				for k, v := range mp {
					if v != nil {
						spec.Env[k] = fmt.Sprint(v)
					}
				}
			}
		}
	}
	if ov := optsTbl.GetString("stdout"); ov.IsString() {
		spec.StdoutMode, _ = s.ToString(ov)
	}
	if ev := optsTbl.GetString("stderr"); ev.IsString() {
		spec.StderrMode, _ = s.ToString(ev)
	}
	if sv := optsTbl.GetString("stdin"); sv.IsString() {
		spec.StdinData, _ = s.ToString(sv)
		spec.HasStdinData = true
	}
	if tv := optsTbl.GetString("timeoutMs"); !tv.IsNil() {
		if tv.IsInt() {
			spec.TimeoutMs = tv.Int()
		} else if tv.IsFloat() && !math.IsNaN(tv.Float()) && !math.IsInf(tv.Float(), 0) {
			spec.TimeoutMs = int64(tv.Float())
		}
	}
	if mv := optsTbl.GetString("maxOutputBytes"); !mv.IsNil() {
		if mv.IsInt() {
			spec.MaxOutputBytes = mv.Int()
		} else if mv.IsFloat() && !math.IsNaN(mv.Float()) && !math.IsInf(mv.Float(), 0) {
			spec.MaxOutputBytes = int64(mv.Float())
		}
	}
	return spec, nil
}

func (m *ProcessManager) startManagedProcess(spec processSpawnSpec) (*managedProcess, error) {
	binaryPath, err := m.resolveCommand(spec.Command)
	if err != nil {
		return nil, err
	}
	cwd, err := m.resolveCwd(spec.Cwd)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("host.process.spawn: instance is closing")
	}
	m.mu.Unlock()

	cmd := buildExecCommand(binaryPath, spec.Args)
	if cwd != "" {
		info, statErr := os.Stat(cwd)
		if statErr != nil || !info.IsDir() {
			return nil, fmt.Errorf("host.process.spawn: cwd %q does not exist or is not a directory", cwd)
		}
		cmd.Dir = cwd
	}
	if len(spec.Env) > 0 {
		env := append([]string(nil), os.Environ()...)
		for k, v := range spec.Env {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
	}
	configureProcessTree(cmd)

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdin = stdinR

	var stdoutR, stdoutW, stderrR, stderrW *os.File
	closePipes := func() {
		if stdinR != nil {
			_ = stdinR.Close()
		}
		if stdinW != nil {
			_ = stdinW.Close()
		}
		if stdoutR != nil {
			_ = stdoutR.Close()
		}
		if stdoutW != nil {
			_ = stdoutW.Close()
		}
		if stderrR != nil {
			_ = stderrR.Close()
		}
		if stderrW != nil {
			_ = stderrW.Close()
		}
	}

	// Leave discarded streams nil so os/exec attaches the OS null device directly
	// (avoids creating an internal pipe that would block cmd.Wait on inherited descendants).
	if !strings.EqualFold(spec.StdoutMode, "discard") {
		stdoutR, stdoutW, err = os.Pipe()
		if err != nil {
			closePipes()
			return nil, err
		}
		cmd.Stdout = stdoutW
	}
	if !strings.EqualFold(spec.StderrMode, "discard") {
		stderrR, stderrW, err = os.Pipe()
		if err != nil {
			closePipes()
			return nil, err
		}
		cmd.Stderr = stderrW
	}

	if err := cmd.Start(); err != nil {
		closePipes()
		return nil, fmt.Errorf("host.process.spawn: start %q: %w", spec.Command, err)
	}
	_ = stdinR.Close()
	stdinR = nil
	if stdoutW != nil {
		_ = stdoutW.Close()
		stdoutW = nil
	}
	if stderrW != nil {
		_ = stderrW.Close()
		stderrW = nil
	}

	tree, err := afterProcessStart(cmd)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		closePipes()
		return nil, fmt.Errorf("host.process.spawn: attach process tree: %w", err)
	}

	proc := &managedProcess{
		mgr:           m,
		cmd:           cmd,
		pid:           cmd.Process.Pid,
		stdin:         stdinW,
		stdinWriteSem: make(chan struct{}, 1),
		stdout:        newUTF8PipeStream(stdoutR),
		stderr:        newUTF8PipeStream(stderrR),
		tree:          tree,
		done:          make(chan struct{}),
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = proc.killTree()
		_ = cmd.Wait()
		proc.closeStreams()
		return nil, errors.New("host.process.spawn: instance closed")
	}
	m.procs[proc] = struct{}{}
	m.mu.Unlock()

	go proc.supervise()
	return proc, nil
}

func (m *ProcessManager) luaSpawn(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	spec, err := parseProcessSpec(s, luatask.Arg(args, 0), "spawn")
	if err != nil {
		return moelua.Nil(), err
	}
	proc, err := m.startManagedProcess(spec)
	if err != nil {
		return moelua.Nil(), err
	}
	mt := s.GetMetatableByName(processMetaName)
	ud, err := s.NewUserdataWithMeta(proc, mt)
	if err != nil {
		_ = proc.killTree()
		proc.closeStreams()
		return moelua.Nil(), luatask.WrapError(err)
	}
	return ud, nil
}

func (m *ProcessManager) luaExecStart(s *moelua.State, args []moelua.Value) (int64, error) {
	spec, err := parseProcessSpec(s, luatask.Arg(args, 0), "exec")
	if err != nil {
		return 0, err
	}
	timeout := defaultProcessExecTimeout
	if spec.TimeoutMs > 0 {
		timeout = min(time.Duration(spec.TimeoutMs)*time.Millisecond, maxProcessExecTimeout)
	}
	var maxOutput int64 = defaultProcessExecOutputBytes
	if spec.MaxOutputBytes > 0 {
		maxOutput = min(spec.MaxOutputBytes, hardMaxProcessExecOutputBytes)
	}

	proc, err := m.startManagedProcess(spec)
	if err != nil {
		return 0, err
	}

	callCtx := m.loop.CurrentCallContext()
	opID, resolve := m.loop.NewAsyncOp()
	go func() {
		defer proc.closeStreams()

		if spec.HasStdinData {
			go func() {
				defer proc.closeStdin()
				_, _ = proc.writeStdin(callCtx, []byte(spec.StdinData))
			}()
		} else {
			proc.closeStdin()
		}

		var outBuf, errBuf bytes.Buffer
		var readWG sync.WaitGroup
		drainStream := func(st *utf8PipeStream, dst *bytes.Buffer) {
			if st == nil {
				return
			}
			for {
				chunk, ok, rerr := st.readChunk(callCtx)
				if rerr != nil || !ok {
					return
				}
				rem := int(maxOutput) - dst.Len()
				if rem > 0 {
					if len(chunk) > rem {
						complete, _ := splitCompleteUTF8([]byte(chunk[:rem]))
						dst.Write(complete)
					} else {
						dst.WriteString(chunk)
					}
				}
			}
		}
		readWG.Go(func() { drainStream(proc.stdout, &outBuf) })
		readWG.Go(func() { drainStream(proc.stderr, &errBuf) })

		var timedOut atomic.Bool
		stopWatch := make(chan struct{})
		watchDone := make(chan struct{})
		abort := func() {
			_ = proc.killTree()
			proc.closeStreams()
		}
		go func() {
			defer close(watchDone)
			wheel := m.wheel.Load()
			if wheel != nil {
				if tm, err := wheel.Create(timeout); err == nil {
					defer tm.Cancel()
					select {
					case <-stopWatch:
						return
					case <-callCtx.Done():
						abort()
						return
					case <-tm.Done():
						timedOut.Store(true)
						abort()
						return
					}
				}
			}
			t := time.NewTimer(timeout)
			defer t.Stop()
			select {
			case <-stopWatch:
			case <-callCtx.Done():
				abort()
			case <-t.C:
				timedOut.Store(true)
				abort()
			}
		}()

		<-proc.done
		readWG.Wait()
		close(stopWatch)
		<-watchDone

		info := proc.exit.Load()
		if info == nil {
			info = &processExitInfo{Code: -1}
		}

		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			res := map[string]any{
				"code":     info.Code,
				"stdout":   outBuf.String(),
				"stderr":   errBuf.String(),
				"timedOut": timedOut.Load(),
			}
			if info.Signal != "" {
				res["signal"] = info.Signal
			}
			if info.Error != "" {
				res["error"] = info.Error
			}
			return luatask.FromGo(s, res)
		})
	}()
	return opID, nil
}

func splitCompleteUTF8(b []byte) (complete, remainder []byte) {
	n := len(b)
	for back := 1; back <= min(utf8.UTFMax-1, n); back++ {
		idx := n - back
		if utf8.RuneStart(b[idx]) {
			if !utf8.FullRune(b[idx:]) {
				return b[:idx], b[idx:]
			}
			break
		}
	}
	return b, nil
}

func (p *managedProcess) supervise() {
	waitErr := p.cmd.Wait()
	p.closeStdin()
	_ = signalProcessTree(p.cmd, p.tree, "SIGKILL")
	p.tree.Close()

	info := &processExitInfo{Code: 0}
	if waitErr != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			info.Code = exitErr.ExitCode()
			if sig := exitSignalName(exitErr); sig != "" {
				info.Signal = sig
			}
		} else {
			info.Code = -1
			info.Error = waitErr.Error()
		}
	}

	p.exit.Store(info)

	p.mgr.mu.Lock()
	delete(p.mgr.procs, p)
	p.mgr.mu.Unlock()

	close(p.done)
}

func (p *managedProcess) writeStdin(ctx context.Context, data []byte) (int, error) {
	if ctx == nil {
		ctx = p.mgr.base
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var baseDone <-chan struct{}
	if p.mgr != nil && p.mgr.base != nil {
		if err := p.mgr.base.Err(); err != nil {
			return 0, err
		}
		baseDone = p.mgr.base.Done()
	}

	select {
	case p.stdinWriteSem <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-baseDone:
		return 0, p.mgr.base.Err()
	}
	defer func() { <-p.stdinWriteSem }()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if p.mgr != nil && p.mgr.base != nil {
		if err := p.mgr.base.Err(); err != nil {
			return 0, err
		}
	}

	p.stdinM.Lock()
	w := p.stdin
	p.stdinM.Unlock()
	if w == nil {
		return 0, errors.New("host.process.writeStdin: stdin is closed")
	}
	if len(data) == 0 {
		return 0, nil
	}

	writeCtx := ctx
	var cancelWrite context.CancelFunc
	var stopBase func() bool
	if p.mgr != nil && p.mgr.base != nil && p.mgr.base != ctx {
		writeCtx, cancelWrite = context.WithCancel(ctx)
		stopBase = context.AfterFunc(p.mgr.base, cancelWrite)
	}
	defer func() {
		if stopBase != nil {
			stopBase()
		}
		if cancelWrite != nil {
			cancelWrite()
		}
	}()

	cleanup := beginPipeWriteInterrupt(writeCtx, w)
	n, err := w.Write(data)
	cleanup()
	if err == nil {
		return n, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if n > 0 {
			return n, fmt.Errorf("host.process.writeStdin: canceled after writing %d/%d bytes: %w", n, len(data), ctxErr)
		}
		return 0, ctxErr
	}
	if p.mgr != nil && p.mgr.base != nil {
		if baseErr := p.mgr.base.Err(); baseErr != nil {
			if n > 0 {
				return n, fmt.Errorf("host.process.writeStdin: closed after writing %d/%d bytes: %w", n, len(data), baseErr)
			}
			return 0, baseErr
		}
	}
	return n, err
}

func (p *managedProcess) closeStdin() {
	p.stdinM.Lock()
	w := p.stdin
	p.stdin = nil
	p.stdinM.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

func (p *managedProcess) closeStreams() {
	if p.stdout != nil {
		p.stdout.Close()
	}
	if p.stderr != nil {
		p.stderr.Close()
	}
}

func (p *managedProcess) killTree() error {
	if p.tree != nil {
		p.tree.SnapshotDescendants()
	}
	p.closeStdin()
	return signalProcessTree(p.cmd, p.tree, "SIGKILL")
}
