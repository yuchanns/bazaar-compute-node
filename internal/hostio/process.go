package hostio

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const defaultRunOutputLimit int64 = 10 * 1024 * 1024

var newlineBytes = []byte{'\n'}

// proc is a running child process; its whole tree ends with it, as 0.3's harnesses
// end their process group or Windows job.
type proc struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	tree    *tree
	writeMu sync.Mutex
}

func (p *proc) end() {
	p.tree.terminate(false)
}

func (p *proc) endAfterExit() {
	p.tree.terminate(true)
}

// cappedBuffer stores up to limit bytes and discards any remainder so pipe
// readers always drain child output without deadlocking on full pipes.
type cappedBuffer struct {
	buf       bytes.Buffer
	limit     int64
	truncated bool
}

func (w *cappedBuffer) Write(p []byte) (int, error) {
	rem := w.limit - int64(w.buf.Len())
	if rem > 0 {
		if int64(len(p)) <= rem {
			_, _ = w.buf.Write(p)
		} else {
			_, _ = w.buf.Write(p[:rem])
			w.truncated = true
		}
	} else if len(p) > 0 {
		w.truncated = true
	}
	return len(p), nil
}

func prepareCommand(c caller, opts table) (plugin.Command, string, error) {
	command := plugin.Command{
		Name: field[string](opts, "command"),
		Args: list(opts, "args"),
		Dir:  field[string](opts, "dir"),
	}
	for _, kv := range pairs(opts, "env") {
		command.Env = append(command.Env, kv[0]+"="+kv[1])
	}
	if command.Name == "" || filepath.Base(command.Name) != command.Name {
		return plugin.Command{}, "", codef(CodeInvalidArgument, "io: command must be a bare executable name: %q", command.Name)
	}
	dir, err := within(c.Workspace, command.Dir)
	if err != nil {
		return plugin.Command{}, "", err
	}
	command.Dir = dir
	if c.grant != nil {
		if err := c.grant.Exec(command); err != nil {
			return plugin.Command{}, "", coded(CodeGrantDenied, err)
		}
	}
	info, err := os.Stat(dir)
	if err != nil {
		return plugin.Command{}, "", err
	}
	if !info.IsDir() {
		return plugin.Command{}, "", codef(CodeInvalidArgument, "io: dir is not a directory: %q", command.Dir)
	}
	path, err := exec.LookPath(command.Name)
	if err != nil {
		return plugin.Command{}, "", err
	}
	return command, path, nil
}

// spawn({command, args, dir, env}) starts command, a bare executable name found on
// PATH, in the workspace or dir relative to it; env adds its entries to the node's
// own environment. Lines arrive as stdout and stderr events, newline included unless
// trim_newline is true, each stream ending with an event that has no line, then exit
// with the exit code.
func (s *service) spawn(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	trim := field[bool](opts, "trim_newline")
	command, path, err := prepareCommand(c, opts)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	cmd := exec.Command(path, command.Args...)
	cmd.Dir = command.Dir
	cmd.Env = append(os.Environ(), command.Env...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		s.reply(c.source, session, nil, err)
		return
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		s.reply(c.source, session, nil, err)
		return
	}
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	group(cmd)
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		s.reply(c.source, session, nil, err)
		return
	}
	_ = stdoutW.Close()
	_ = stderrW.Close()
	t, err := adopt(cmd)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		s.reply(c.source, session, nil, err)
		return
	}
	p := &proc{cmd: cmd, stdin: stdin, tree: t}
	id := s.open(c, func() { s.runCleanup(p.end) })
	s.procs[id] = p
	s.reply(c.source, session, []any{id}, nil)

	var lines sync.WaitGroup
	for kind, r := range map[string]io.Reader{"stdout": stdoutR, "stderr": stderrR} {
		lines.Go(func() {
			reader := bufio.NewReader(r)
			for {
				line, err := reader.ReadString('\n')
				if line != "" {
					if trim {
						line = trimNewline(line)
					}
					s.event(c.source, id, kind, line)
				}
				if err != nil {
					// a kind with no line is the end of that stream
					s.event(c.source, id, kind)
					return
				}
			}
		})
	}
	go func() {
		err := cmd.Wait()
		code := int64(-1)
		if cmd.ProcessState != nil {
			code = int64(cmd.ProcessState.ExitCode())
		}
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			code = -1
		}
		// Terminate remaining descendants once the direct child exits so inherited
		// stdout/stderr write ends close and the stream readers reach EOF cleanly.
		p.endAfterExit()
		lines.Wait()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		s.push(forget{c.source, id})
		s.push(gone{id})
		s.event(c.source, id, "exit", code)
	}()
}

// gone drops a finished process from the table writes look it up in.
type gone struct{ id int64 }

// proc returns c's process id.
func (s *service) proc(c caller, args []any) (*proc, error) {
	id := arg[int64](args, 0)
	p, ok := s.procs[id]
	if !ok {
		return nil, codef(CodeNotFound, "io: no process %d", id)
	}
	if _, ok := s.owners[c.source][id]; !ok {
		return nil, codef(CodeNotFound, "io: no process %d", id)
	}
	return p, nil
}

// runProcess({command, args, dir, env, stdin, timeout_ms, max_output_bytes}) runs a
// short-lived child process to completion, concurrently draining stdout and stderr up
// to max_output_bytes per stream (default 10 MiB), and terminates the entire process
// tree on timeout, owner exit, node shutdown, or direct-child exit.
func (s *service) runProcess(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	timeoutMs, timeoutDur, err := optTimeout(opts, "timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	maxBytes := field[int64](opts, "max_output_bytes")
	if maxBytes < 0 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: negative max_output_bytes"))
		return
	}
	if maxBytes == 0 {
		maxBytes = defaultRunOutputLimit
	}
	command, path, err := prepareCommand(c, opts)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	stdinData := field[string](opts, "stdin")

	ctx, cancel := context.WithCancel(context.Background())
	pendingID := s.open(c, cancel)
	s.cleanupWG.Add(1)
	go func() {
		defer s.cleanupWG.Done()
		defer s.push(forget{c.source, pendingID})
		defer cancel()

		runCtx := ctx
		if timeoutDur > 0 {
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, timeoutDur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			runCtx = bounded
		}
		if runCtx.Err() != nil {
			s.reply(c.source, session, nil, runCtx.Err())
			return
		}

		cmd := exec.Command(path, command.Args...)
		cmd.Dir = command.Dir
		cmd.Env = append(os.Environ(), command.Env...)

		var stdinR, stdinW *os.File
		if stdinData != "" {
			stdinR, stdinW, err = os.Pipe()
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			cmd.Stdin = stdinR
		}
		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			if stdinR != nil {
				_ = stdinR.Close()
				_ = stdinW.Close()
			}
			s.reply(c.source, session, nil, err)
			return
		}
		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			if stdinR != nil {
				_ = stdinR.Close()
				_ = stdinW.Close()
			}
			_ = stdoutR.Close()
			_ = stdoutW.Close()
			s.reply(c.source, session, nil, err)
			return
		}
		cmd.Stdout = stdoutW
		cmd.Stderr = stderrW
		group(cmd)
		if err := cmd.Start(); err != nil {
			if stdinR != nil {
				_ = stdinR.Close()
				_ = stdinW.Close()
			}
			_ = stdoutR.Close()
			_ = stdoutW.Close()
			_ = stderrR.Close()
			_ = stderrW.Close()
			s.reply(c.source, session, nil, err)
			return
		}
		if stdinR != nil {
			_ = stdinR.Close()
		}
		_ = stdoutW.Close()
		_ = stderrW.Close()

		var closeStdinOnce sync.Once
		closeStdin := func() {
			if stdinW != nil {
				closeStdinOnce.Do(func() { _ = stdinW.Close() })
			}
		}

		t, err := adopt(cmd)
		if err != nil {
			closeStdin()
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			_ = stdoutR.Close()
			_ = stderrR.Close()
			s.reply(c.source, session, nil, err)
			return
		}
		p := &proc{cmd: cmd, stdin: stdinW, tree: t}

		done := make(chan struct{})
		var watchWG sync.WaitGroup
		watchWG.Go(func() {
			select {
			case <-runCtx.Done():
				closeStdin()
				p.end()
			case <-done:
			}
		})

		stdoutBuf := cappedBuffer{limit: maxBytes}
		stderrBuf := cappedBuffer{limit: maxBytes}
		var ioWG sync.WaitGroup
		if stdinW != nil {
			ioWG.Go(func() {
				defer closeStdin()
				_, _ = io.WriteString(stdinW, stdinData)
			})
		}
		ioWG.Go(func() {
			defer stdoutR.Close()
			_, _ = io.Copy(&stdoutBuf, stdoutR)
		})
		ioWG.Go(func() {
			defer stderrR.Close()
			_, _ = io.Copy(&stderrBuf, stderrR)
		})

		waitErr := cmd.Wait()
		p.endAfterExit()
		closeStdin()
		ioWG.Wait()
		close(done)
		watchWG.Wait()

		if cause := context.Cause(runCtx); cause != nil && errors.Is(cause, context.DeadlineExceeded) {
			s.reply(c.source, session, nil, codef(CodeTimeout, "io: timed out after %dms", timeoutMs))
			return
		}
		if ctx.Err() != nil {
			s.reply(c.source, session, nil, ctx.Err())
			return
		}
		code := int64(-1)
		if cmd.ProcessState != nil {
			code = int64(cmd.ProcessState.ExitCode())
		}
		var exit *exec.ExitError
		if waitErr != nil && !errors.As(waitErr, &exit) {
			s.reply(c.source, session, nil, waitErr)
			return
		}
		s.reply(c.source, session, []any{map[string]any{
			"code":      code,
			"stdout":    stdoutBuf.buf.String(),
			"stderr":    stderrBuf.buf.String(),
			"truncated": stdoutBuf.truncated || stderrBuf.truncated,
		}}, nil)
	}()
}

// write(id, data) writes data to the process's stdin.
func (s *service) write(c caller, session int32, args []any) {
	p, err := s.proc(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	data := arg[string](args, 1)
	go func() {
		p.writeMu.Lock()
		_, err := io.WriteString(p.stdin, data)
		p.writeMu.Unlock()
		s.reply(c.source, session, nil, err)
	}()
}

// writeLine(id, data) writes data followed by a single '\n' to the process's stdin
// atomically with respect to concurrent writes on the same process.
func (s *service) writeLine(c caller, session int32, args []any) {
	p, err := s.proc(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	data := arg[string](args, 1)
	go func() {
		p.writeMu.Lock()
		var err error
		switch {
		case len(data) == 0:
			_, err = p.stdin.Write(newlineBytes)
		case len(data) <= 4096:
			var buf [4097]byte
			copy(buf[:], data)
			buf[len(data)] = '\n'
			_, err = p.stdin.Write(buf[:len(data)+1])
		default:
			_, err = io.WriteString(p.stdin, data)
			if err == nil {
				_, err = p.stdin.Write(newlineBytes)
			}
		}
		p.writeMu.Unlock()
		s.reply(c.source, session, nil, err)
	}()
}

func (s *service) closeStdin(c caller, session int32, args []any) {
	p, err := s.proc(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	s.runCleanup(func() {
		p.tree.snapshot()
		err := p.stdin.Close()
		s.reply(c.source, session, nil, err)
	})
}

// kill(id) ends the process and everything it started; exit still follows.
func (s *service) kill(c caller, session int32, args []any) {
	p, err := s.proc(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	s.runCleanup(func() {
		p.end()
		s.reply(c.source, session, nil, nil)
	})
}

// within resolves dir against workspace; an empty dir is the workspace itself.
func within(workspace, dir string) (string, error) {
	if dir == "" {
		return workspace, nil
	}
	if dir == "~" || strings.HasPrefix(dir, "~/") || strings.HasPrefix(dir, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(home, dir[1:])
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(workspace, dir)
	}
	return filepath.Clean(dir), nil
}

// trimNewline drops one trailing "\n" or "\r\n".
func trimNewline(line string) string {
	n := len(line)
	if n > 0 && line[n-1] == '\n' {
		n--
		if n > 0 && line[n-1] == '\r' {
			n--
		}
	}
	return line[:n]
}
