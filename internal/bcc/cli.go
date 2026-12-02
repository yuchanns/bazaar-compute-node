package bcc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func init() {
	// bcc executes inside the bcn node process, never as a double-clicked console app.
	cobra.MousetrapHelpText = ""
}

// Invocation carries one bcc command execution from the shim into the node.
type Invocation struct {
	Args  []string
	CWD   string
	Stdin []byte
	Env   map[string]string
}

// Outcome is the stdout, stderr and exit status returned to the shim.
type Outcome struct {
	ExitCode int    `json:"exit_code"`
	Stdout   string `json:"stdout,omitempty"`
	Stderr   string `json:"stderr,omitempty"`
}

// Invoker calls a node remote service (e.g. messages.request).
type Invoker func(ctx context.Context, service, method string, args ...any) (any, error)

// CommandError is 0.3's BccCommandError: a structured command failure rendered to stderr.
type CommandError struct {
	Code       string
	Message    string
	DraftSaved bool
	NextAction string
}

func (e *CommandError) Error() string { return e.Message }

type usageError struct {
	message string
}

func (e *usageError) Error() string { return e.message }

type runtimeError struct {
	err error
}

func (e *runtimeError) Error() string { return e.err.Error() }
func (e *runtimeError) Unwrap() error { return e.err }

// Run parses inv as a 0.3 bcc invocation, executes it through invoke, and returns its Outcome.
func Run(ctx context.Context, inv Invocation, invoke Invoker) Outcome {
	showInbox, err := resolveInboxVisibility(inv.Env)
	if err != nil {
		return Outcome{ExitCode: 1, Stderr: "Error: " + err.Error() + "\n"}
	}
	loc := resolveLocation(inv.Env["TZ"])

	var stdout, stderr bytes.Buffer
	root := newRootCommand(inv, invoke, showInbox, loc)
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	args := inv.Args
	if args == nil {
		args = []string{}
	}
	root.SetArgs(args)

	cmd, err := root.ExecuteContextC(ctx)
	if err == nil {
		return Outcome{ExitCode: 0, Stdout: stdout.String()}
	}
	var cmdErr *CommandError
	if errors.As(err, &cmdErr) {
		return Outcome{ExitCode: 1, Stderr: FormatError(cmdErr.Message, cmdErr.Code, cmdErr.DraftSaved, cmdErr.NextAction) + "\n"}
	}
	var runErr *runtimeError
	if errors.As(err, &runErr) {
		return Outcome{ExitCode: 1, Stderr: "Error: " + runErr.Error() + "\n"}
	}
	cmdPath := "bcc"
	if cmd != nil {
		cmdPath = cmd.CommandPath()
	}
	return Outcome{
		ExitCode: 2,
		Stderr:   fmt.Sprintf("Error: %s\nRun '%s --help' for usage.\n", err.Error(), cmdPath),
	}
}

func newRootCommand(inv Invocation, invoke Invoker, showInbox bool, loc *time.Location) *cobra.Command {
	root := &cobra.Command{
		Use:   "bcc",
		Short: "Session-scoped collaboration commands for a Bazaar Compute Node",
		Long: "Session-scoped collaboration commands for a Bazaar Compute Node. Use these " +
			"commands from the current agent session to inspect messages, send replies, " +
			"manage thread attention, and schedule persistent reminders.",
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.SetHelpCommand(&cobra.Command{Hidden: true})

	root.AddCommand(
		newMessageCommand(inv, invoke, loc),
		newThreadCommand(inv, invoke),
		newReminderCommand(inv, invoke),
		newNodeCommand(inv, invoke),
	)
	if showInbox {
		root.AddCommand(newInboxCommand(inv, invoke))
	}
	return root
}

func newMessageCommand(inv Invocation, invoke Invoker, loc *time.Location) *cobra.Command {
	msgCmd := &cobra.Command{
		Use:   "message",
		Short: "Message operations",
	}
	msgCmd.AddCommand(
		newMessageCheckCommand(inv, invoke, loc),
		newMessageReadCommand(inv, invoke, loc),
		newMessageSearchCommand(inv, invoke, loc),
		newMessageSendCommand(inv, invoke),
	)
	return msgCmd
}

func newMessageCheckCommand(inv Invocation, invoke Invoker, loc *time.Location) *cobra.Command {
	return &cobra.Command{
		Use:   "check",
		Short: "Drain the agent inbox (non-blocking). Acks delivered seqs before returning.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "message", "check", nil)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), FormatCheck(res, loc))
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
}

func newMessageReadCommand(inv Invocation, invoke Invoker, loc *time.Location) *cobra.Command {
	var (
		target string
		around string
		limit  int64
	)
	cmd := &cobra.Command{
		Use:   "read",
		Short: "Read message history for a channel, DM, or thread",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{
				"target": target,
				"limit":  limit,
			}
			if cmd.Flags().Changed("around") {
				payload["around_message_id"] = around
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "message", "read", payload)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), FormatRead(res, loc))
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&target, "target", "", "DM/thread target to read, as shown by `bcc message check`.")
	cmd.Flags().StringVar(&around, "around", "", "Center the history window around this local message id.")
	cmd.Flags().Int64Var(&limit, "limit", 100, "Maximum number of history messages to return.")
	_ = cmd.MarkFlagRequired("target")
	return cmd
}

func newMessageSearchCommand(inv Invocation, invoke Invoker, loc *time.Location) *cobra.Command {
	var (
		query    string
		target   string
		sender   string
		after    string
		before   string
		sortMode string
		limit    int64
		offset   int64
	)
	cmd := &cobra.Command{
		Use:   "search",
		Short: "Search readable message history in the current actor's conversations",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if sortMode != "time" && sortMode != "relevance" {
				return &usageError{message: fmt.Sprintf("Invalid value for '--sort': '%s' is not one of 'time', 'relevance'.", sortMode)}
			}
			if limit < 1 || limit > 50 {
				return &usageError{message: fmt.Sprintf("Invalid value for '--limit': %d is not in the range 1<=x<=50.", limit)}
			}
			if offset < 0 {
				return &usageError{message: fmt.Sprintf("Invalid value for '--offset': %d is not in the range x>=0.", offset)}
			}
			payload := map[string]any{
				"query":  query,
				"sort":   sortMode,
				"limit":  limit,
				"offset": offset,
			}
			if cmd.Flags().Changed("target") {
				payload["target"] = target
			}
			if cmd.Flags().Changed("sender") {
				payload["sender"] = sender
			}
			if cmd.Flags().Changed("after") {
				ms, err := parseTimeBound(after, false, loc)
				if err != nil {
					return &usageError{message: "Invalid value for '--after': Use an ISO 8601 date or datetime."}
				}
				payload["after_ms"] = ms
			}
			if cmd.Flags().Changed("before") {
				ms, err := parseTimeBound(before, true, loc)
				if err != nil {
					return &usageError{message: "Invalid value for '--before': Use an ISO 8601 date or datetime."}
				}
				payload["before_ms"] = ms
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "message", "search", payload)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), FormatSearch(res, loc))
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&query, "query", "", "Literal body fragments; the first five whitespace-separated fragments must match.")
	cmd.Flags().StringVar(&target, "target", "", "Restrict to a single readable conversation.")
	cmd.Flags().StringVar(&sender, "sender", "", "Full sender handle or id, or self for outgoing messages.")
	cmd.Flags().StringVar(&after, "after", "", "Inclusive ISO 8601 lower bound; dates start at local midnight.")
	cmd.Flags().StringVar(&before, "before", "", "Inclusive ISO 8601 upper bound; dates end at local day's end.")
	cmd.Flags().StringVar(&sortMode, "sort", "time", "Result sort order (time|relevance).")
	cmd.Flags().Int64Var(&limit, "limit", 20, "Maximum number of results to return (1<=x<=50).")
	cmd.Flags().Int64Var(&offset, "offset", 0, "Result offset (x>=0).")
	return cmd
}

func newMessageSendCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var (
		target      string
		replyTo     string
		attachments []string
		sendDraft   bool
	)
	cmd := &cobra.Command{
		Use:   "send",
		Short: "Send a message to a channel, DM, or thread",
		Long: "Send a message through the current Channel. The message body is read from " +
			"stdin. A recent `bcc message check` or `bcc message read` snapshot is required " +
			"before delivery.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			hasReplyTo := cmd.Flags().Changed("reply-to")
			if sendDraft && (hasReplyTo || len(attachments) > 0) {
				return &CommandError{
					Code:    "INVALID_SEND_DRAFT",
					Message: "--send-draft cannot be combined with --reply-to or --attachment",
				}
			}
			body := ""
			if !sendDraft {
				body = string(inv.Stdin)
			}
			absPaths := make([]any, 0, len(attachments))
			for _, p := range attachments {
				if filepath.IsAbs(p) {
					absPaths = append(absPaths, p)
				} else if inv.CWD != "" {
					absPaths = append(absPaths, filepath.Join(inv.CWD, p))
				} else if abs, absErr := filepath.Abs(p); absErr == nil {
					absPaths = append(absPaths, abs)
				} else {
					absPaths = append(absPaths, p)
				}
			}
			payload := map[string]any{
				"target":           target,
				"body":             body,
				"send_draft":       sendDraft,
				"attachment_paths": absPaths,
			}
			if hasReplyTo {
				payload["reply_to_message_id"] = replyTo
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "message", "send", payload)
			if err != nil {
				return err
			}
			text, fmtErr := FormatSend(res)
			if fmtErr != nil {
				return fmtErr
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), text)
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&target, "target", "", "DM/thread target to reply to.")
	cmd.Flags().StringVar(&replyTo, "reply-to", "", "Optional local message id to reply to within the target.")
	cmd.Flags().StringArrayVar(&attachments, "attachment", nil, "Workspace file to attach; repeat the option for multiple files.")
	cmd.Flags().BoolVar(&sendDraft, "send-draft", false, "Send this target's active draft unchanged after rechecking freshness.")
	_ = cmd.MarkFlagRequired("target")
	return cmd
}

func newThreadCommand(inv Invocation, invoke Invoker) *cobra.Command {
	threadCmd := &cobra.Command{
		Use:   "thread",
		Short: "Thread attention operations",
	}
	var target string
	unfollowCmd := &cobra.Command{
		Use:   "unfollow",
		Short: "Stop following a thread you no longer need ordinary delivery for",
		Long: "Stop following the current group/thread target for future message wakes. This " +
			"does not affect Reminder ownership or Reminder wakes.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "thread", "unfollow", map[string]any{
				"target": target,
			})
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), FormatUnfollow(res))
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	unfollowCmd.Flags().StringVar(&target, "target", "", "Group/thread target to unfollow.")
	_ = unfollowCmd.MarkFlagRequired("target")
	threadCmd.AddCommand(unfollowCmd)
	return threadCmd
}

func newInboxCommand(inv Invocation, invoke Invoker) *cobra.Command {
	inboxCmd := &cobra.Command{
		Use:   "inbox",
		Short: "Inbox target summary operations",
	}
	inboxCmd.AddCommand(&cobra.Command{
		Use:   "check",
		Short: "Show pending inbox targets without draining or reading message content.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "messages", "inbox", "check", nil)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), FormatInboxCheck(res))
			if err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	})
	return inboxCmd
}

func newReminderCommand(inv Invocation, invoke Invoker) *cobra.Command {
	remCmd := &cobra.Command{
		Use:   "reminder",
		Short: "Reminder operations",
	}
	remCmd.AddCommand(
		newReminderScheduleCommand(inv, invoke),
		newReminderListCommand(inv, invoke),
		newReminderSnoozeCommand(inv, invoke),
		newReminderUpdateCommand(inv, invoke),
		newReminderCancelCommand(inv, invoke),
	)
	return remCmd
}

func newReminderScheduleCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var (
		title        string
		delaySeconds int64
		fireAt       string
		repeat       string
		tz           string
		messageID    string
	)
	cmd := &cobra.Command{
		Use:   "schedule",
		Short: "Schedule a one-time or recurring Reminder.",
		Long: "Schedule a persistent Reminder anchored to an inbound message in the " +
			"current session. --title and --message-id are required. Provide at least " +
			"one of --delay-seconds, --fire-at, or --repeat; --delay-seconds and " +
			"--fire-at cannot be combined.\n\n" +
			"Recurrence rules: every:15m | every:2h | every:1d | daily@09:00 | " +
			"weekly:mon,fri@09:00. Use --tz with calendar recurrences when a specific " +
			"IANA timezone is required.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{}
			if cmd.Flags().Changed("title") {
				payload["title"] = title
			}
			if cmd.Flags().Changed("delay-seconds") {
				payload["delay_seconds"] = delaySeconds
			}
			if cmd.Flags().Changed("fire-at") {
				payload["fire_at"] = fireAt
			}
			if cmd.Flags().Changed("repeat") {
				payload["repeat_rule"] = repeat
			}
			if cmd.Flags().Changed("tz") {
				payload["timezone"] = tz
			}
			if cmd.Flags().Changed("message-id") {
				payload["message_id"] = messageID
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "reminder", "reminder", "schedule", payload)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatReminderSchedule(res)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&title, "title", "", "Required short description of what the Reminder is about.")
	cmd.Flags().Int64Var(&delaySeconds, "delay-seconds", 0, "Fire this many seconds from command evaluation time.")
	cmd.Flags().StringVar(&fireAt, "fire-at", "", "Absolute ISO-8601 timestamp for the first fire.")
	cmd.Flags().StringVar(&repeat, "repeat", "", "Optional recurrence rule; see supported grammar above.")
	cmd.Flags().StringVar(&tz, "tz", "", "IANA timezone for calendar recurrence, for example Asia/Shanghai.")
	cmd.Flags().StringVar(&messageID, "message-id", "", "Required full uuid for the local inbound message used as anchor.")
	return cmd
}

func newReminderListCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var (
		allFlag bool
		status  string
	)
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List your own reminders (defaults to scheduled and fired)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{
				"all": allFlag,
			}
			if cmd.Flags().Changed("status") {
				payload["status"] = status
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "reminder", "reminder", "list", payload)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatReminderList(res)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&allFlag, "all", false, "Include canceled reminders")
	cmd.Flags().StringVar(&status, "status", "", "Comma-separated statuses (scheduled,fired,canceled). Default: scheduled,fired")
	return cmd
}

func newReminderSnoozeCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var (
		reminderID string
		by         string
	)
	cmd := &cobra.Command{
		Use:   "snooze",
		Short: "Snooze a scheduled or fired reminder",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{}
			if cmd.Flags().Changed("id") {
				payload["reminder_id"] = reminderID
			}
			if cmd.Flags().Changed("by") {
				payload["by"] = by
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "reminder", "reminder", "snooze", payload)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatReminderSnooze(res)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&reminderID, "id", "", "Reminder id (full uuid)")
	cmd.Flags().StringVar(&by, "by", "", "Snooze duration, e.g. 30m, 2h, 1d")
	return cmd
}

func newReminderUpdateCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var (
		reminderID string
		fireAt     string
		inDuration string
		cadence    string
		title      string
	)
	cmd := &cobra.Command{
		Use:   "update",
		Short: "Update one field on a scheduled reminder",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{}
			if cmd.Flags().Changed("id") {
				payload["reminder_id"] = reminderID
			}
			if cmd.Flags().Changed("fire-at") {
				payload["fire_at"] = fireAt
			}
			if cmd.Flags().Changed("in") {
				payload["in"] = inDuration
			}
			if cmd.Flags().Changed("cadence") {
				payload["cadence"] = cadence
			}
			if cmd.Flags().Changed("title") {
				payload["title"] = title
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "reminder", "reminder", "update", payload)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatReminderUpdate(res)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&reminderID, "id", "", "Reminder id (full uuid)")
	cmd.Flags().StringVar(&fireAt, "fire-at", "", "New absolute next fire time")
	cmd.Flags().StringVar(&inDuration, "in", "", "New relative next fire time, e.g. 30m, 2h")
	cmd.Flags().StringVar(&cadence, "cadence", "", "New recurrence rule: every:15m | daily@09:00 | weekly:mon,fri@09:00")
	cmd.Flags().StringVar(&title, "title", "", "New reminder title")
	return cmd
}

func newReminderCancelCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var reminderID string
	cmd := &cobra.Command{
		Use:   "cancel",
		Short: "Cancel a scheduled reminder by id (full uuid)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload := map[string]any{}
			if cmd.Flags().Changed("id") {
				payload["reminder_id"] = reminderID
			}
			res, err := sendRequest(cmd.Context(), inv.Env, invoke, "reminder", "reminder", "cancel", payload)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatReminderCancel(res)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&reminderID, "id", "", "Reminder id (full uuid)")
	return cmd
}

const nodeDistribution = "bazaar-compute"

func newNodeCommand(inv Invocation, invoke Invoker) *cobra.Command {
	nodeCmd := &cobra.Command{
		Use:   "node",
		Short: "Operations on the node this session runs on",
	}
	nodeCmd.AddCommand(
		newNodeVersionCommand(invoke),
		newNodeUpgradeCommand(inv, invoke),
	)
	return nodeCmd
}

func newNodeVersionCommand(invoke Invoker) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Report the version this node is running",
		Long: "Report the bcn version of the running node process, which is what " +
			"an upgrade has to change to have taken effect.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			raw, err := invoke(cmd.Context(), "node", "version")
			if err != nil {
				return &CommandError{Code: "COMMAND_FAILED", Message: err.Error()}
			}
			ver := strVal(raw)
			if ver == "" {
				return &CommandError{Code: "COMMAND_FAILED", Message: "node version is unavailable"}
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatNodeVersion(nodeDistribution, ver)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
}

func newNodeUpgradeCommand(inv Invocation, invoke Invoker) *cobra.Command {
	var messageID string
	cmd := &cobra.Command{
		Use:   "upgrade",
		Short: "Install the newer bcn release and restart this node",
		Long: "Install the newer bcn release announced in the inbox notice, schedule a " +
			"reminder so you can report the outcome once the node is back, and " +
			"restart the node. Run it only after the user agrees to upgrade.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			rawInstalled, err := invoke(ctx, "node", "version")
			if err != nil {
				return &CommandError{Code: "COMMAND_FAILED", Message: err.Error()}
			}
			installed := strVal(rawInstalled)

			rawAvailable, err := invoke(ctx, "node", "available")
			if err != nil {
				return &CommandError{Code: "COMMAND_FAILED", Message: err.Error()}
			}
			version := strVal(rawAvailable)
			if version == "" {
				return &CommandError{
					Code:       "UPGRADE_NOT_AVAILABLE",
					Message:    "No newer release has been announced for this node.",
					NextAction: "Wait for the inbox notice to name one.",
				}
			}

			if _, err := invoke(ctx, "node", "install", version); err != nil {
				var re *ipc.RemoteError
				if errors.As(err, &re) && re.Type == "UnsupportedUpgrade" {
					return &CommandError{
						Code:       "UPGRADE_UNSUPPORTED",
						Message:    re.Message,
						NextAction: fmt.Sprintf("Tell the user to stop the node and install bcn %s, or to run it as a system service.", version),
					}
				}
				return &CommandError{
					Code:       "UPGRADE_INSTALL_FAILED",
					Message:    err.Error(),
					NextAction: "Tell the user the node keeps running on the installed version.",
				}
			}

			// The release is installed, so a missing follow-up is no reason to keep running the old one.
			reminderID := ""
			if scheduled, err := sendRequest(ctx, inv.Env, invoke, "reminder", "reminder", "schedule", map[string]any{
				"title":         fmt.Sprintf("Report the outcome of upgrading to %s", version),
				"delay_seconds": int64(60),
				"message_id":    messageID,
			}); err == nil {
				reminderID = strVal(mapVal(scheduled["reminder"])["reminder_id"])
			}

			// Restarting is the system service's: once the node exits, the host service
			// starts the new release again.
			if _, err := invoke(ctx, "system-service", "restart"); err != nil {
				msg := err.Error()
				var re *ipc.RemoteError
				if errors.As(err, &re) && re.Type == "LookupError" {
					msg = fmt.Sprintf("%s %s is installed, but this node is not run by the system service, so it cannot restart itself.", nodeDistribution, version)
				}
				return &CommandError{
					Code:       "UPGRADE_RESTART_UNAVAILABLE",
					Message:    msg,
					NextAction: "Tell the user to restart bcn to run the new release, or to run it as a system service.",
				}
			}

			if _, err := fmt.Fprintln(cmd.OutOrStdout(), FormatNodeUpgrade(nodeDistribution, installed, version, reminderID)); err != nil {
				return &runtimeError{err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&messageID, "message-id", "", "Full uuid of the local inbound message the follow-up reminder anchors to.")
	_ = cmd.MarkFlagRequired("message-id")
	return cmd
}

func resolveLocation(tz string) *time.Location {
	if tz == "" {
		return time.Local
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.Local
	}
	return loc
}

// resolveInboxVisibility mirrors 0.3's bcc.py:37-48: inbox is registered only when
// the resolved actor is an Agent (dangerous_individual mode).
func resolveInboxVisibility(env map[string]string) (bool, error) {
	agentID := env["BCN_AGENT_ID"]
	mode := env["BCN_AGENT_MODE"]
	if agentID == "" || mode == "" {
		return false, nil
	}
	if mode != "session" && mode != "dangerous_individual" {
		return false, fmt.Errorf("'%s' is not a valid Mode", mode)
	}
	actorID := env["BCN_ACTOR_ID"]
	if actorID != "" {
		if mode == "dangerous_individual" {
			if actorID != agentID {
				return false, fmt.Errorf("unknown actor: %s", actorID)
			}
			return true, nil
		}
		return false, nil
	}
	return mode == "dangerous_individual", nil
}

func sendRequest(ctx context.Context, env map[string]string, invoke Invoker, service, resource, command string, payload map[string]any) (map[string]any, error) {
	if env["BCN_ENDPOINT"] == "" {
		return nil, &CommandError{Code: "LOCAL_ENDPOINT_REQUIRED", Message: "BCN_ENDPOINT is not set"}
	}
	reqEnv := func(name, code string) (string, error) {
		v := env[name]
		if v == "" {
			return "", &CommandError{Code: code, Message: name + " is not set"}
		}
		return v, nil
	}
	agentID, err := reqEnv("BCN_AGENT_ID", "AGENT_REQUIRED")
	if err != nil {
		return nil, err
	}
	actorID, err := reqEnv("BCN_ACTOR_ID", "SESSION_REQUIRED")
	if err != nil {
		return nil, err
	}
	sessionID, err := reqEnv("BCN_RUNTIME_SESSION_ID", "SESSION_BINDING_REQUIRED")
	if err != nil {
		return nil, err
	}
	capability, err := reqEnv("BCN_COMMAND_CAPABILITY", "SESSION_BINDING_REQUIRED")
	if err != nil {
		return nil, err
	}
	req := map[string]any{
		"kind":               "command",
		"resource":           resource,
		"command":            command,
		"agent_id":           agentID,
		"actor_id":           actorID,
		"runtime_session_id": sessionID,
		"session_capability": capability,
	}
	for k, v := range payload {
		req[k] = v
	}
	raw, err := invoke(ctx, service, "request", req)
	if err != nil {
		return nil, &CommandError{Code: "COMMAND_FAILED", Message: err.Error()}
	}
	resp := mapVal(raw)
	if resp == nil || !boolVal(resp["ok"]) {
		code := strVal(resp["code"])
		if code == "" {
			code = "COMMAND_FAILED"
		}
		msg := strVal(resp["error"])
		if msg == "" {
			msg = "command failed"
		}
		return nil, &CommandError{
			Code:       code,
			Message:    msg,
			DraftSaved: boolVal(resp["draft_saved"]),
			NextAction: strVal(resp["next_action"]),
		}
	}
	result := mapVal(resp["result"])
	if result == nil {
		result = map[string]any{}
	}
	return result, nil
}

// parseTimeBound mirrors 0.3's _parse_time_bound: ISO 8601 date (local midnight or
// 23:59:59.999) or ISO 8601 datetime (naive values interpreted in loc).
func parseTimeBound(text string, endOfDay bool, loc *time.Location) (int64, error) {
	if loc == nil {
		loc = time.Local
	}
	s := strings.TrimSpace(text)
	if len(s) == 10 {
		if d, err := time.ParseInLocation("2006-01-02", s, loc); err == nil {
			if endOfDay {
				d = time.Date(d.Year(), d.Month(), d.Day(), 23, 59, 59, 999999000, loc)
			}
			return d.UnixMilli(), nil
		}
	}
	norm := strings.Replace(s, " ", "T", 1)
	if strings.HasSuffix(norm, "z") {
		norm = norm[:len(norm)-1] + "Z"
	}
	zonedLayouts := []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05-0700",
		"2006-01-02T15:04:05.999999999-0700",
		"2006-01-02T15:04Z07:00",
		"2006-01-02T15:04-0700",
	}
	for _, layout := range zonedLayouts {
		if t, err := time.Parse(layout, norm); err == nil {
			return t.UnixMilli(), nil
		}
	}
	naiveLayouts := []string{
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
	}
	for _, layout := range naiveLayouts {
		if t, err := time.ParseInLocation(layout, norm, loc); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("invalid ISO 8601 time: %s", text)
}
