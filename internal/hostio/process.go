package hostio

import (
	"bufio"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// proc is a running child process; its whole tree ends with it, as 0.3's harnesses
// end their process group or Windows job.
type proc struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	tree  *tree
}

func (p *proc) end() {
	p.tree.terminate(false)
}

func (p *proc) endAfterExit() {
	p.tree.terminate(true)
}

// spawn({command, args, dir, env}) starts command, a bare executable name found on
// PATH, in the workspace or dir relative to it; env adds its entries to the node's
// own environment. Lines arrive as stdout and stderr events, newline included unless
// trim_newline is true, each stream ending with an event that has no line, then exit
// with the exit code.
func (s *service) spawn(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	command := plugin.Command{
		Name: field[string](opts, "command"),
		Args: list(opts, "args"),
		Dir:  field[string](opts, "dir"),
	}
	trim := field[bool](opts, "trim_newline")
	for _, kv := range pairs(opts, "env") {
		command.Env = append(command.Env, kv[0]+"="+kv[1])
	}
	if command.Name == "" || filepath.Base(command.Name) != command.Name {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: command must be a bare executable name: %q", command.Name))
		return
	}
	dir, err := within(c.Workspace, command.Dir)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	command.Dir = dir
	if c.grant != nil {
		if err := c.grant.Exec(command); err != nil {
			s.reply(c.source, session, nil, coded(CodeGrantDenied, err))
			return
		}
	}
	path, err := exec.LookPath(command.Name)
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

// write(id, data) writes data to the process's stdin.
func (s *service) write(c caller, session int32, args []any) {
	p, err := s.proc(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	data := arg[string](args, 1)
	go func() {
		_, err := io.WriteString(p.stdin, data)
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
