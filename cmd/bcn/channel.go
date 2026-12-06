package main

import (
	"context"
	_ "embed"
	"encoding/base64"
	"fmt"
	"html/template"
	"net"
	"net/http"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"

	"github.com/spf13/cobra"
)

//go:embed web/login.html
var loginPage string

var loginTemplate = template.Must(template.New("login").Parse(loginPage))

func channelCommand(n *node) *cobra.Command {
	cmd := &cobra.Command{Use: "channel", Short: "Manage agent channels"}
	cmd.AddCommand(&cobra.Command{
		Use:   "login AGENT [CHANNEL]",
		Short: "Log a channel of an agent in",
		Long: "Runs the channel's login in the running node and opens it in the browser.\n" +
			"CHANNEL is a connection such as telegram:0, or a kind the agent has once; it may be\n" +
			"omitted when the agent has one channel.",
		Args: cobra.RangeArgs(1, 2),
		RunE: func(c *cobra.Command, args []string) error {
			var channel any
			if len(args) == 2 {
				channel = args[1]
			}
			return login(c.Context(), n, newUI(c.OutOrStdout()), args[0], channel)
		},
	})
	return cmd
}

type loginInfo struct {
	Agent, Channel, Message, URL string
	QRCode                       []byte
	agentID, loginID             string
}

func login(ctx context.Context, n *node, u ui, agent string, channel any) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	raw, err := n.remote(ctx, "channel", "login_start", agent, channel, false)
	if err != nil {
		return err
	}
	out, _ := raw.(map[string]any)
	text := func(k string) string { v, _ := out[k].(string); return v }
	info := loginInfo{Agent: agent, Channel: text("channel"), Message: text("message"), URL: text("url"),
		agentID: text("agent_id"), loginID: text("login_id")}
	if png := text("qrcode_png"); png != "" {
		if info.QRCode, err = base64.StdEncoding.DecodeString(png); err != nil {
			return err
		}
	}
	cancel := func() {
		// the node keeps the login otherwise until the channel gives up on it
		_, _ = n.remote(context.WithoutCancel(ctx), "channel", "login_cancel", info.agentID, info.loginID)
	}
	page, finish, closePage, err := serveLogin(info)
	if err != nil {
		cancel()
		return err
	}
	defer closePage()
	if info.Message != "" {
		u.println(info.Message)
	}
	u.println("Opening " + page)
	if err := openBrowser(page); err != nil {
		u.println("Open it in a browser to continue.")
	}
	raw, err = n.remote(ctx, "channel", "login_wait", info.agentID, info.loginID)
	if err != nil {
		if ctx.Err() != nil {
			cancel()
			finish("Canceled.")
			return ctx.Err()
		}
		finish("Login failed: " + err.Error())
		return err
	}
	name := info.Channel
	if out, ok := raw.(map[string]any); ok {
		if identity, ok := out["identity"].(map[string]any); ok {
			if v, ok := identity["name"].(string); ok && v != "" {
				name = v
			}
		}
	}
	done := "Logged in as " + name + "."
	finish(done)
	u.println(done)
	return nil
}

// serveLogin shows info on a page of its own at 127.0.0.1; finish gives the page the
// outcome it waits for, and close stops serving once that answer is out.
func serveLogin(info loginInfo) (string, func(string), func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, nil, err
	}
	outcome := make(chan struct{})
	var result string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = loginTemplate.Execute(w, info)
	})
	mux.HandleFunc("GET /qrcode.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(info.QRCode)
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-outcome:
			_, _ = fmt.Fprint(w, result)
		case <-r.Context().Done():
		}
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(ln) }()
	finish := func(text string) {
		result = text
		close(outcome)
	}
	return "http://" + ln.Addr().String() + "/", finish, func() { _ = server.Shutdown(context.Background()) }, nil
}

func openBrowser(url string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	// some openers stay until the browser closes; the login must not wait on them
	go func() { _ = cmd.Wait() }()
	return nil
}
