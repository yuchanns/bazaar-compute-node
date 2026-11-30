package bcc

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

type wrapperView struct {
	AgentID  string
	Mode     string
	Endpoint string
}

// InstallWrapper writes the agent's pure-script bcc launcher into
// <workspace>/.bcn/bin/ (bcc on Unix, bcc.cmd + bcc.ps1 on Windows).
func InstallWrapper(workspace, agentID, mode, endpoint string) (string, error) {
	dir := filepath.Join(workspace, ".bcn", "bin")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(dir, 0o700); err != nil {
			return "", err
		}
		target := filepath.Join(dir, "bcc")
		content := renderUnixWrapper(agentID, mode, endpoint)
		if err := os.WriteFile(target, []byte(content), 0o700); err != nil {
			_ = RemoveWrapper(workspace)
			return "", err
		}
		if err := os.Chmod(target, 0o700); err != nil {
			_ = RemoveWrapper(workspace)
			return "", err
		}
		return target, nil
	}
	cmdPath := filepath.Join(dir, "bcc.cmd")
	psPath := filepath.Join(dir, "bcc.ps1")
	if err := os.WriteFile(cmdPath, []byte(renderWindowsCmd(agentID, mode)), 0o700); err != nil {
		_ = RemoveWrapper(workspace)
		return "", err
	}
	if err := os.WriteFile(psPath, []byte(renderWindowsPS(agentID, mode, endpoint)), 0o700); err != nil {
		_ = RemoveWrapper(workspace)
		return "", err
	}
	return cmdPath, nil
}

// RemoveWrapper removes the agent's workspace-owned bcc launcher files.
func RemoveWrapper(workspace string) error {
	dir := filepath.Join(workspace, ".bcn", "bin")
	names := []string{"bcc"}
	if runtime.GOOS == "windows" {
		names = []string{"bcc.cmd", "bcc.ps1"}
	}
	var firstErr error
	for _, name := range names {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func psQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func renderUnixWrapper(agentID, mode, endpoint string) string {
	return renderTemplate("bcc.sh.tpl", wrapperView{
		AgentID:  shellQuote(agentID),
		Mode:     shellQuote(mode),
		Endpoint: shellQuote(endpoint),
	})
}

func renderWindowsCmd(agentID, mode string) string {
	out := renderTemplate("bcc.cmd.tpl", wrapperView{
		AgentID: agentID,
		Mode:    mode,
	})
	return strings.ReplaceAll(out, "\n", "\r\n")
}

func renderWindowsPS(agentID, mode, endpoint string) string {
	return renderTemplate("bcc.ps1.tpl", wrapperView{
		AgentID:  psQuote(agentID),
		Mode:     psQuote(mode),
		Endpoint: psQuote(endpoint),
	})
}
