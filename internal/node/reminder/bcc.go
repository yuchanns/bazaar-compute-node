package reminder

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

const (
	MethodSchedule = "reminder.schedule"
	MethodList     = "reminder.list"
	MethodSnooze   = "reminder.snooze"
	MethodUpdate   = "reminder.update"
	MethodCancel   = "reminder.cancel"
)

type ScheduleParams struct {
	Title        string `json:"title"`
	MessageID    string `json:"messageId"`
	DelaySeconds *int   `json:"delaySeconds,omitempty"`
	FireAt       string `json:"fireAt,omitempty"`
	RepeatRule   string `json:"repeatRule,omitempty"`
	Timezone     string `json:"timezone,omitempty"`
}

type ListParams struct {
	All    bool   `json:"all,omitempty"`
	Status string `json:"status,omitempty"`
}

type ListResult struct {
	Reminders []Reminder `json:"reminders"`
}

type SnoozeParams struct {
	ReminderID string `json:"reminderId"`
	By         string `json:"by"`
}

type UpdateParams struct {
	ReminderID string  `json:"reminderId"`
	FireAt     *string `json:"fireAt,omitempty"`
	In         *string `json:"in,omitempty"`
	Cadence    *string `json:"cadence,omitempty"`
	Title      *string `json:"title,omitempty"`
}

type CancelParams struct {
	ReminderID string `json:"reminderId"`
}

type SingleResult struct {
	Reminder Reminder `json:"reminder"`
}

// RegisterIPC registers all 5 `reminder.*` IPC handlers onto srv.
func RegisterIPC(srv *ipc.Server, store *Store) {
	scope := func(claims ipc.SessionClaims) string {
		if claims.Mode == config.ModeDangerousIndividual {
			return ""
		}
		return strings.TrimSpace(claims.ConversationID)
	}
	mapErr := func(err error) error {
		var rpcErr *ipc.RPCError
		if errors.As(err, &rpcErr) {
			return rpcErr
		}
		var cmdErr *conversation.CommandError
		if errors.As(err, &cmdErr) {
			return &ipc.RPCError{
				Code:       cmdErr.Code,
				Message:    cmdErr.Message,
				DraftSaved: cmdErr.DraftSaved,
				NextAction: cmdErr.NextAction,
			}
		}
		return &ipc.RPCError{Code: "REMINDER_FAILED", Message: err.Error()}
	}

	srv.RegisterNoTimeout(MethodSchedule, func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p ScheduleParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		r, err := store.Schedule(ctx, ScheduleRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			Title:               p.Title,
			MessageID:           p.MessageID,
			DelaySeconds:        p.DelaySeconds,
			FireAt:              p.FireAt,
			RepeatRule:          p.RepeatRule,
			Timezone:            p.Timezone,
		})
		if err != nil {
			return nil, mapErr(err)
		}
		return SingleResult{Reminder: *r}, nil
	})

	srv.RegisterNoTimeout(MethodList, func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p ListParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		var statuses []string
		if strings.TrimSpace(p.Status) != "" {
			statuses = []string{p.Status}
		}
		list, err := store.List(ctx, ListRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			All:                 p.All,
			Statuses:            statuses,
		})
		if err != nil {
			return nil, mapErr(err)
		}
		return ListResult{Reminders: list}, nil
	})

	srv.RegisterNoTimeout(MethodSnooze, func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p SnoozeParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		r, err := store.Snooze(ctx, SnoozeRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			ReminderID:          p.ReminderID,
			By:                  p.By,
		})
		if err != nil {
			return nil, mapErr(err)
		}
		return SingleResult{Reminder: *r}, nil
	})

	srv.RegisterNoTimeout(MethodUpdate, func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p UpdateParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		r, err := store.Update(ctx, UpdateRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			ReminderID:          p.ReminderID,
			FireAt:              p.FireAt,
			InDuration:          p.In,
			Cadence:             p.Cadence,
			Title:               p.Title,
		})
		if err != nil {
			return nil, mapErr(err)
		}
		return SingleResult{Reminder: *r}, nil
	})

	srv.RegisterNoTimeout(MethodCancel, func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p CancelParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		r, err := store.Cancel(ctx, CancelRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			ReminderID:          p.ReminderID,
		})
		if err != nil {
			return nil, mapErr(err)
		}
		return SingleResult{Reminder: *r}, nil
	})
}

// FormatScheduled renders `bcc reminder schedule` output matching 0.3 reminder_schedule.tpl.
func FormatScheduled(r Reminder) string {
	cadence := "one-time"
	if r.RepeatRule != "" {
		cadence = r.RepeatRule
	}
	quotedTitle := bcc.QuoteJSONString(r.Title)
	return fmt.Sprintf("Reminder scheduled: #%s (%s) %s\nNext: %s",
		r.ID, cadence, quotedTitle, FormatUTCTimestamp(r.FireAt))
}

// FormatList renders `bcc reminder list` output matching 0.3 reminder_list.tpl.
func FormatList(reminders []Reminder) string {
	if len(reminders) == 0 {
		return "No reminders."
	}
	lines := make([]string, 0, len(reminders))
	for _, r := range reminders {
		cadence := "one-time"
		if r.Status != StatusFired && r.RepeatRule != "" {
			cadence = r.RepeatRule
		}
		var tsField string
		switch r.Status {
		case StatusScheduled:
			tsField = "next=" + FormatUTCTimestamp(r.FireAt)
		case StatusFired:
			tsField = "fired_at=" + FormatUTCTimestamp(r.FiredAt)
		case StatusCanceled:
			tsField = "canceled_at=" + FormatUTCTimestamp(r.CanceledAt)
		default:
			continue
		}
		quotedTitle := bcc.QuoteJSONString(r.Title)
		lines = append(lines, fmt.Sprintf("#%s [%s] (%s) %s %s anchor=%s",
			r.ID, r.Status, cadence, tsField, quotedTitle, r.AnchorMessageID))
	}
	if len(lines) == 0 {
		return "No reminders."
	}
	return strings.Join(lines, "\n")
}

// FormatMutation renders snooze/update/cancel output matching 0.3 reminder_mutation.tpl.
func FormatMutation(verb string, r Reminder, includeNext bool) string {
	if includeNext && r.FireAt > 0 {
		return fmt.Sprintf("Reminder %s: #%s\nNext: %s", verb, r.ID, FormatUTCTimestamp(r.FireAt))
	}
	return fmt.Sprintf("Reminder %s: #%s", verb, r.ID)
}

func parseReminderFlags(fs *flag.FlagSet, args []string, stderr io.Writer) (exitCode int, ok bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "unexpected argument: %s\n", fs.Arg(0))
		return 2, false
	}
	return 0, true
}

// CLISubcommand returns the `bcc reminder` handler pluggable into bcc.CLIOptions.Extra["reminder"].
func CLISubcommand() bcc.SubcommandHandler {
	return func(ctx context.Context, client *bcc.Client, args []string, _ io.Reader, stdout, stderr io.Writer) int {
		if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
			fmt.Fprintln(stdout, "Usage: bcc reminder <schedule|list|snooze|update|cancel> [options]")
			return 0
		}
		switch args[0] {
		case "schedule":
			fs := flag.NewFlagSet("bcc reminder schedule", flag.ContinueOnError)
			fs.SetOutput(stderr)
			title := fs.String("title", "", "Required short description of what the Reminder is about.")
			messageID := fs.String("message-id", "", "Required full UUID of the local inbound anchor message.")
			delaySec := fs.Int("delay-seconds", 0, "Fire this many seconds from evaluation time.")
			fireAt := fs.String("fire-at", "", "Absolute ISO-8601 timestamp with offset.")
			repeat := fs.String("repeat", "", "Recurrence rule: every:15m | daily@09:00 | weekly:mon,fri@09:00.")
			tz := fs.String("tz", "", "IANA timezone for calendar recurrence.")
			if code, ok := parseReminderFlags(fs, args[1:], stderr); !ok {
				return code
			}
			var delayPtr *int
			fs.Visit(func(f *flag.Flag) {
				if f.Name == "delay-seconds" {
					v := *delaySec
					delayPtr = &v
				}
			})
			var res SingleResult
			if err := client.Call(ctx, MethodSchedule, ScheduleParams{
				Title:        *title,
				MessageID:    *messageID,
				DelaySeconds: delayPtr,
				FireAt:       *fireAt,
				RepeatRule:   *repeat,
				Timezone:     *tz,
			}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatScheduled(res.Reminder))
			return 0

		case "list":
			fs := flag.NewFlagSet("bcc reminder list", flag.ContinueOnError)
			fs.SetOutput(stderr)
			all := fs.Bool("all", false, "Include canceled reminders.")
			status := fs.String("status", "", "Comma-separated statuses (scheduled,fired,canceled).")
			if code, ok := parseReminderFlags(fs, args[1:], stderr); !ok {
				return code
			}
			var res ListResult
			if err := client.Call(ctx, MethodList, ListParams{
				All:    *all,
				Status: *status,
			}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatList(res.Reminders))
			return 0

		case "snooze":
			fs := flag.NewFlagSet("bcc reminder snooze", flag.ContinueOnError)
			fs.SetOutput(stderr)
			id := fs.String("id", "", "Reminder id (full UUID).")
			by := fs.String("by", "", "Snooze duration, e.g. 30m, 2h, 1d.")
			if code, ok := parseReminderFlags(fs, args[1:], stderr); !ok {
				return code
			}
			var res SingleResult
			if err := client.Call(ctx, MethodSnooze, SnoozeParams{
				ReminderID: *id,
				By:         *by,
			}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatMutation("snoozed", res.Reminder, true))
			return 0

		case "update":
			fs := flag.NewFlagSet("bcc reminder update", flag.ContinueOnError)
			fs.SetOutput(stderr)
			id := fs.String("id", "", "Reminder id (full UUID).")
			fireAt := fs.String("fire-at", "", "New absolute next fire time.")
			inDur := fs.String("in", "", "New relative next fire time, e.g. 30m, 2h.")
			cadence := fs.String("cadence", "", "New recurrence rule.")
			repeatAlias := fs.String("repeat", "", "Alias for --cadence.")
			title := fs.String("title", "", "New reminder title.")
			if code, ok := parseReminderFlags(fs, args[1:], stderr); !ok {
				return code
			}
			params := UpdateParams{ReminderID: *id}
			var sawCadence, sawRepeat bool
			fs.Visit(func(f *flag.Flag) {
				switch f.Name {
				case "fire-at":
					v := *fireAt
					params.FireAt = &v
				case "in":
					v := *inDur
					params.In = &v
				case "cadence":
					sawCadence = true
					v := *cadence
					params.Cadence = &v
				case "repeat":
					sawRepeat = true
					v := *repeatAlias
					params.Cadence = &v
				case "title":
					v := *title
					params.Title = &v
				}
			})
			if sawCadence && sawRepeat {
				fmt.Fprintln(stderr, bcc.FormatError(&ipc.RPCError{
					Code:    "REMINDER_UPDATE_FAILED",
					Message: "--cadence and --repeat cannot be combined",
				}))
				return 1
			}
			var res SingleResult
			if err := client.Call(ctx, MethodUpdate, params, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatMutation("updated", res.Reminder, true))
			return 0

		case "cancel":
			fs := flag.NewFlagSet("bcc reminder cancel", flag.ContinueOnError)
			fs.SetOutput(stderr)
			id := fs.String("id", "", "Reminder id (full UUID).")
			if code, ok := parseReminderFlags(fs, args[1:], stderr); !ok {
				return code
			}
			var res SingleResult
			if err := client.Call(ctx, MethodCancel, CancelParams{
				ReminderID: *id,
			}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatMutation("canceled", res.Reminder, false))
			return 0

		default:
			fmt.Fprintf(stderr, "Error: unsupported reminder command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
			return 2
		}
	}
}
