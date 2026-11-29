package bcc

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

// Client invokes bcc methods over the node's local IPC endpoint (or directly in-process via Invoker).
type Client struct {
	Endpoint string
	Token    string
	Invoker  func(ctx context.Context, method string, params any, out any) error
}

func (c *Client) Call(ctx context.Context, method string, params any, out any) error {
	if c.Invoker != nil {
		return c.Invoker(ctx, method, params, out)
	}
	if strings.TrimSpace(c.Endpoint) == "" {
		return &ipc.RPCError{Code: "IPC_NOT_CONFIGURED", Message: "BCN_IPC_ENDPOINT is not set"}
	}
	return ipc.Call(ctx, c.Endpoint, c.Token, method, params, out)
}

// SubcommandHandler handles extensible resource groups (e.g. "reminder", "node") mounted on bcc.
type SubcommandHandler func(ctx context.Context, client *Client, args []string, stdin io.Reader, stdout, stderr io.Writer) int

// CLIOptions configures RunCLI.
type CLIOptions struct {
	WorkDir string
	Mode    string
	Extra   map[string]SubcommandHandler
}

// RunCLI executes the embedded `bcc` CLI command family and returns a process exit code.
func RunCLI(ctx context.Context, client *Client, args []string, stdin io.Reader, stdout, stderr io.Writer, opts CLIOptions) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printRootHelp(stdout, opts.Mode, opts.Extra)
		return 0
	}
	resource := args[0]
	rest := args[1:]

	switch resource {
	case "inbox":
		if strings.EqualFold(strings.TrimSpace(opts.Mode), config.ModeSession) {
			fmt.Fprintf(stderr, "Error: unsupported command resource: %s\nCode: UNKNOWN_RESOURCE\n", resource)
			return 2
		}
		return runInbox(ctx, client, rest, stdout, stderr)
	case "message":
		return runMessage(ctx, client, rest, stdin, stdout, stderr, opts.WorkDir)
	case "thread":
		return runThread(ctx, client, rest, stdout, stderr)
	default:
		if opts.Extra != nil {
			if fn, ok := opts.Extra[resource]; ok {
				return fn(ctx, client, rest, stdin, stdout, stderr)
			}
		}
		fmt.Fprintf(stderr, "Error: unsupported command resource: %s\nCode: UNKNOWN_RESOURCE\n", resource)
		return 2
	}
}

func printRootHelp(w io.Writer, mode string, extra map[string]SubcommandHandler) {
	fmt.Fprintln(w, "Usage: bcc <resource> <command> [options]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Resources:")
	if !strings.EqualFold(strings.TrimSpace(mode), config.ModeSession) {
		fmt.Fprintln(w, "  inbox      Inbox target summary operations (check)")
	}
	fmt.Fprintln(w, "  message    Message operations (check, read, send, search)")
	fmt.Fprintln(w, "  thread     Thread attention operations (unfollow)")
	if _, ok := extra["reminder"]; ok {
		fmt.Fprintln(w, "  reminder   Reminder operations (schedule, list, snooze, update, cancel)")
	}
	if _, ok := extra["node"]; ok {
		fmt.Fprintln(w, "  node       Node operations (version)")
	}
}

func parseNoExtraArgs(fs *flag.FlagSet, args []string, stderr io.Writer) int {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "Error: unexpected arguments: %s\nCode: INVALID_COMMAND\n", strings.Join(fs.Args(), " "))
		return 2
	}
	return -1
}

func runInbox(ctx context.Context, client *Client, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(stdout, "Usage: bcc inbox check")
		return 0
	}
	if args[0] != "check" {
		fmt.Fprintf(stderr, "Error: unsupported inbox command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
		return 2
	}
	fs := flag.NewFlagSet("bcc inbox check", flag.ContinueOnError)
	fs.SetOutput(stdout)
	if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
		return rc
	}
	var res InboxCheckResult
	if err := client.Call(ctx, MethodInboxCheck, map[string]any{}, &res); err != nil {
		fmt.Fprintln(stderr, FormatError(err))
		return 1
	}
	fmt.Fprintln(stdout, FormatInboxCheck(res.Targets))
	return 0
}

func runThread(ctx context.Context, client *Client, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(stdout, "Usage: bcc thread unfollow --target <target>")
		return 0
	}
	if args[0] != "unfollow" {
		fmt.Fprintf(stderr, "Error: unsupported thread command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
		return 2
	}
	fs := flag.NewFlagSet("bcc thread unfollow", flag.ContinueOnError)
	fs.SetOutput(stderr)
	target := fs.String("target", "", "Group/thread target to unfollow.")
	if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
		return rc
	}
	if strings.TrimSpace(*target) == "" {
		fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "TARGET_REQUIRED", Message: "--target is required"}))
		return 2
	}
	var res conversation.UnfollowResult
	if err := client.Call(ctx, MethodThreadUnfollow, ThreadUnfollowParams{Target: *target}, &res); err != nil {
		fmt.Fprintln(stderr, FormatError(err))
		return 1
	}
	fmt.Fprintln(stdout, FormatUnfollow(&res))
	return 0
}

func runMessage(ctx context.Context, client *Client, args []string, stdin io.Reader, stdout, stderr io.Writer, workDir string) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(stdout, "Usage: bcc message <check|read|send|search> [options]")
		return 0
	}
	switch args[0] {
	case "check":
		fs := flag.NewFlagSet("bcc message check", flag.ContinueOnError)
		fs.SetOutput(stdout)
		if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
			return rc
		}
		var res conversation.CheckResult
		if err := client.Call(ctx, MethodMessageCheck, map[string]any{}, &res); err != nil {
			fmt.Fprintln(stderr, FormatError(err))
			return 1
		}
		fmt.Fprintln(stdout, FormatCheck(&res))
		return 0

	case "read":
		fs := flag.NewFlagSet("bcc message read", flag.ContinueOnError)
		fs.SetOutput(stderr)
		target := fs.String("target", "", "DM/thread target to read.")
		around := fs.String("around", "", "Center history window around this local message id.")
		limit := fs.Int("limit", 100, "Maximum number of history messages to return.")
		if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
			return rc
		}
		if strings.TrimSpace(*target) == "" {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "TARGET_REQUIRED", Message: "--target is required"}))
			return 2
		}
		if *limit <= 0 {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_LIMIT", Message: "limit must be a positive integer"}))
			return 2
		}
		var res conversation.ReadResult
		if err := client.Call(ctx, MethodMessageRead, MessageReadParams{
			Target:          *target,
			AroundMessageID: *around,
			Limit:           *limit,
		}, &res); err != nil {
			fmt.Fprintln(stderr, FormatError(err))
			return 1
		}
		fmt.Fprintln(stdout, FormatRead(&res))
		return 0

	case "send":
		fs := flag.NewFlagSet("bcc message send", flag.ContinueOnError)
		fs.SetOutput(stderr)
		target := fs.String("target", "", "DM/thread target to reply to.")
		replyTo := fs.String("reply-to", "", "Optional local message id to reply to within the target.")
		sendDraft := fs.Bool("send-draft", false, "Send this target's active draft unchanged after rechecking freshness.")
		var attachments stringListFlag
		fs.Var(&attachments, "attachment", "Workspace file to attach; repeatable.")
		if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
			return rc
		}
		if strings.TrimSpace(*target) == "" {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "TARGET_REQUIRED", Message: "--target is required"}))
			return 2
		}
		if *sendDraft && (*replyTo != "" || len(attachments) > 0) {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{
				Code:    "INVALID_SEND_DRAFT",
				Message: "--send-draft cannot be combined with --reply-to or --attachment",
			}))
			return 1
		}
		body := ""
		if !*sendDraft && stdin != nil {
			raw, err := io.ReadAll(stdin)
			if err != nil {
				fmt.Fprintln(stderr, FormatError(err))
				return 1
			}
			body = string(raw)
		}
		absAtts := make([]string, 0, len(attachments))
		for _, p := range attachments {
			var abs string
			var err error
			if filepath.IsAbs(p) {
				abs = filepath.Clean(p)
			} else if strings.TrimSpace(workDir) != "" {
				abs = filepath.Clean(filepath.Join(workDir, p))
			} else {
				abs, err = filepath.Abs(p)
			}
			if err != nil {
				fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_ATTACHMENTS", Message: err.Error()}))
				return 1
			}
			absAtts = append(absAtts, abs)
		}
		var res MessageSendResult
		if err := client.Call(ctx, MethodMessageSend, MessageSendParams{
			Target:          *target,
			Body:            body,
			ReplyToID:       *replyTo,
			AttachmentPaths: absAtts,
			SendDraft:       *sendDraft,
		}, &res); err != nil {
			fmt.Fprintln(stderr, FormatError(err))
			return 1
		}
		fmt.Fprintln(stdout, res.Text)
		return 0

	case "search":
		fs := flag.NewFlagSet("bcc message search", flag.ContinueOnError)
		fs.SetOutput(stderr)
		query := fs.String("query", "", "Literal body fragments; first 5 whitespace-separated fragments must match.")
		target := fs.String("target", "", "Restrict to a single readable conversation.")
		sender := fs.String("sender", "", "Full sender handle or id, or self for outgoing messages.")
		afterStr := fs.String("after", "", "Inclusive ISO 8601 lower bound; dates start at local midnight.")
		beforeStr := fs.String("before", "", "Inclusive ISO 8601 upper bound; dates end at local day's end.")
		sortBy := fs.String("sort", "time", "Sort order: time or relevance.")
		limit := fs.Int("limit", 20, "Maximum results to return (1-50).")
		offset := fs.Int("offset", 0, "Result pagination offset.")
		if rc := parseNoExtraArgs(fs, args[1:], stderr); rc >= 0 {
			return rc
		}
		seenFlags := make(map[string]bool)
		fs.Visit(func(f *flag.Flag) {
			seenFlags[f.Name] = true
		})
		// Match 0.3 message.py:80-113 (F40): CLI validates limit [1,50], offset >= 0,
		// case-sensitive sort choice, and parses explicit --after/--before even when empty.
		if *limit < 1 || *limit > 50 {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_LIMIT", Message: "search limit must be between 1 and 50"}))
			return 2
		}
		if *offset < 0 {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_OFFSET", Message: "offset must be a non-negative integer"}))
			return 2
		}
		if *sortBy != "time" && *sortBy != "relevance" {
			fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_SORT", Message: "sort must be time or relevance"}))
			return 2
		}
		var afterMs, beforeMs *int64
		if seenFlags["after"] {
			ms, err := parseSearchBound(*afterStr, false)
			if err != nil {
				fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_TIME", Message: "Use an ISO 8601 date or datetime for --after."}))
				return 2
			}
			afterMs = &ms
		}
		if seenFlags["before"] {
			ms, err := parseSearchBound(*beforeStr, true)
			if err != nil {
				fmt.Fprintln(stderr, FormatError(&ipc.RPCError{Code: "INVALID_TIME", Message: "Use an ISO 8601 date or datetime for --before."}))
				return 2
			}
			beforeMs = &ms
		}
		var res conversation.SearchResult
		if err := client.Call(ctx, MethodMessageSearch, MessageSearchParams{
			Query:     *query,
			Target:    *target,
			Sender:    *sender,
			SenderSet: seenFlags["sender"],
			AfterMs:   afterMs,
			BeforeMs:  beforeMs,
			Sort:      *sortBy,
			Limit:     *limit,
			LimitSet:  seenFlags["limit"],
			Offset:    *offset,
		}, &res); err != nil {
			fmt.Fprintln(stderr, FormatError(err))
			return 1
		}
		fmt.Fprintln(stdout, FormatSearch(&res))
		return 0

	default:
		fmt.Fprintf(stderr, "Error: unsupported message command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
		return 2
	}
}

type stringListFlag []string

func (s *stringListFlag) String() string { return strings.Join(*s, ",") }
func (s *stringListFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// parseSearchBound parses an ISO 8601 date (YYYY-MM-DD -> local start or end of day)
// or full ISO 8601 / RFC 3339 datetime (with or without seconds, Z/±HH:MM/±HHMM offset,
// comma fractions, or naive local time) into Unix milliseconds (matching 0.3 message.py:93-109).
func parseSearchBound(raw string, endOfDay bool) (int64, error) {
	s := strings.TrimSpace(raw)
	if len(s) == 10 && s[4] == '-' && s[7] == '-' {
		d, err := time.ParseInLocation("2006-01-02", s, time.Local)
		if err != nil {
			return 0, err
		}
		if endOfDay {
			d = time.Date(d.Year(), d.Month(), d.Day(), 23, 59, 59, 999_000_000, time.Local)
		}
		return d.UnixMilli(), nil
	}
	norm := strings.Replace(strings.ReplaceAll(s, ",", "."), "t", "T", 1)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999-0700",
		"2006-01-02T15:04:05-0700",
		"2006-01-02T15:04Z07:00",
		"2006-01-02T15:04-0700",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04Z07:00",
		"2006-01-02 15:04-0700",
		"20060102T150405Z07:00",
		"20060102T150405-0700",
	} {
		if t, err := time.Parse(layout, norm); err == nil {
			return t.UnixMilli(), nil
		}
	}
	for _, layout := range []string{
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
	} {
		if t, err := time.ParseInLocation(layout, norm, time.Local); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("invalid ISO 8601 date/datetime: %q", raw)
}
