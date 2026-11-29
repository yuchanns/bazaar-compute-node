package reminder

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"sync"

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
	Title        string  `json:"title"`
	MessageID    string  `json:"messageId"`
	DelaySeconds *int    `json:"delaySeconds,omitempty"`
	FireAt       *string `json:"fireAt,omitempty"`
	RepeatRule   *string `json:"repeatRule,omitempty"`
	Timezone     *string `json:"timezone,omitempty"`
}

type ListParams struct {
	All    bool    `json:"all,omitempty"`
	Status *string `json:"status,omitempty"`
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

type activeReminderCall struct {
	agentID string
	cancel  context.CancelFunc
}

// Dispatcher wires reminder IPC handlers onto an ipc.Server with graceful admission control
// and in-flight draining (mirroring 0.3 ReminderCommandDispatcher, R7/D11/F16/F62).
type Dispatcher struct {
	store *Store

	mu            sync.Mutex
	accepting     bool
	stoppedAgents map[string]bool
	inFlight      int
	agentInFlight map[string]int
	drainedCh     chan struct{}
	agentDrained  map[string]chan struct{}
	nextCallID    uint64
	activeCalls   map[uint64]activeReminderCall
}

// NewDispatcher creates a reminder IPC Dispatcher (accepting by default).
func NewDispatcher(store *Store) *Dispatcher {
	return &Dispatcher{
		store:         store,
		accepting:     true,
		stoppedAgents: make(map[string]bool),
		agentInFlight: make(map[string]int),
		agentDrained:  make(map[string]chan struct{}),
		activeCalls:   make(map[uint64]activeReminderCall),
	}
}

// StartAccepting enables handling of incoming reminder IPC commands.
func (d *Dispatcher) StartAccepting() {
	d.mu.Lock()
	d.accepting = true
	d.mu.Unlock()
}

// StopAccepting rejects new reminder IPC commands with SERVICE_NOT_READY.
func (d *Dispatcher) StopAccepting() {
	d.mu.Lock()
	d.accepting = false
	d.mu.Unlock()
}

// StartAcceptingAgent re-enables reminder command admission for agentID after restart.
func (d *Dispatcher) StartAcceptingAgent(agentID string) {
	d.mu.Lock()
	delete(d.stoppedAgents, agentID)
	d.mu.Unlock()
}

// StopAcceptingAgent rejects new reminder commands for agentID while draining in-flight ones (F16).
func (d *Dispatcher) StopAcceptingAgent(agentID string) {
	d.mu.Lock()
	d.stoppedAgents[agentID] = true
	d.mu.Unlock()
}

// Drain stops accepting new reminder commands and waits until all in-flight commands finish.
// On ctx expiry (F62), cancels remaining in-flight handler contexts and waits for convergence.
func (d *Dispatcher) Drain(ctx context.Context) error {
	d.mu.Lock()
	d.accepting = false
	if d.inFlight == 0 {
		d.mu.Unlock()
		return nil
	}
	if d.drainedCh == nil {
		d.drainedCh = make(chan struct{})
	}
	ch := d.drainedCh
	d.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		d.mu.Lock()
		for _, ac := range d.activeCalls {
			ac.cancel()
		}
		if d.inFlight == 0 {
			d.mu.Unlock()
			return ctx.Err()
		}
		if d.drainedCh == nil {
			d.drainedCh = make(chan struct{})
		}
		waitCh := d.drainedCh
		d.mu.Unlock()
		<-waitCh
		return ctx.Err()
	}
}

// DrainAgent stops admitting new reminder commands for agentID and drains in-flight ones (F16/F62).
func (d *Dispatcher) DrainAgent(ctx context.Context, agentID string) error {
	d.mu.Lock()
	d.stoppedAgents[agentID] = true
	if d.agentInFlight[agentID] == 0 {
		d.mu.Unlock()
		return nil
	}
	ch := d.agentDrained[agentID]
	if ch == nil {
		ch = make(chan struct{})
		d.agentDrained[agentID] = ch
	}
	d.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		d.mu.Lock()
		for _, ac := range d.activeCalls {
			if ac.agentID == agentID {
				ac.cancel()
			}
		}
		if d.agentInFlight[agentID] == 0 {
			d.mu.Unlock()
			return ctx.Err()
		}
		waitCh := d.agentDrained[agentID]
		if waitCh == nil {
			waitCh = make(chan struct{})
			d.agentDrained[agentID] = waitCh
		}
		d.mu.Unlock()
		<-waitCh
		return ctx.Err()
	}
}

// Register binds all 5 `reminder.*` IPC handlers onto srv without artificial RPC deadlines.
func (d *Dispatcher) Register(srv *ipc.Server) {
	store := d.store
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
	wrap := func(fn ipc.Handler) ipc.Handler {
		return func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
			agentID := strings.TrimSpace(claims.AgentID)
			d.mu.Lock()
			if !d.accepting || d.stoppedAgents[agentID] {
				d.mu.Unlock()
				return nil, &ipc.RPCError{
					Code:    "SERVICE_NOT_READY",
					Message: "reminder command service is not accepting requests",
				}
			}
			if agentID == "" {
				d.mu.Unlock()
				return nil, &ipc.RPCError{
					Code:    "SESSION_REQUIRED",
					Message: "authenticated agent session is required",
				}
			}
			callCtx, callCancel := context.WithCancel(ctx)
			d.nextCallID++
			callID := d.nextCallID
			d.inFlight++
			d.agentInFlight[agentID]++
			d.activeCalls[callID] = activeReminderCall{agentID: agentID, cancel: callCancel}
			d.mu.Unlock()
			defer func() {
				callCancel()
				d.mu.Lock()
				delete(d.activeCalls, callID)
				d.inFlight--
				d.agentInFlight[agentID]--
				if d.agentInFlight[agentID] <= 0 {
					delete(d.agentInFlight, agentID)
					if ch := d.agentDrained[agentID]; ch != nil {
						close(ch)
						delete(d.agentDrained, agentID)
					}
				}
				if d.inFlight == 0 && d.drainedCh != nil {
					close(d.drainedCh)
					d.drainedCh = nil
				}
				d.mu.Unlock()
			}()

			res, err := fn(callCtx, claims, raw)
			if err != nil {
				return nil, mapErr(err)
			}
			return res, nil
		}
	}

	srv.RegisterNoTimeout(MethodSchedule, wrap(func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		evaluatedAtMs := store.nowMs()
		var p ScheduleParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		req := ScheduleRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			Title:               p.Title,
			MessageID:           p.MessageID,
			DelaySeconds:        p.DelaySeconds,
			EvaluatedAtMs:       evaluatedAtMs,
		}
		if p.FireAt != nil {
			req.FireAt = *p.FireAt
			req.FireAtSet = true
		}
		if p.RepeatRule != nil {
			req.RepeatRule = *p.RepeatRule
			req.RepeatRuleSet = true
		}
		if p.Timezone != nil {
			req.Timezone = *p.Timezone
			req.TimezoneSet = true
		}
		r, err := store.Schedule(ctx, req)
		if err != nil {
			return nil, err
		}
		return SingleResult{Reminder: *r}, nil
	}))

	srv.RegisterNoTimeout(MethodList, wrap(func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p ListParams
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &p); err != nil {
				return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
			}
		}
		req := ListRequest{
			AgentID:             claims.AgentID,
			ScopeConversationID: scope(claims),
			All:                 p.All,
		}
		if p.Status != nil {
			req.StatusSet = true
			req.Statuses = []string{*p.Status}
		}
		list, err := store.List(ctx, req)
		if err != nil {
			return nil, err
		}
		return ListResult{Reminders: list}, nil
	}))

	srv.RegisterNoTimeout(MethodSnooze, wrap(func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		evaluatedAtMs := store.nowMs()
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
			EvaluatedAtMs:       evaluatedAtMs,
		})
		if err != nil {
			return nil, err
		}
		return SingleResult{Reminder: *r}, nil
	}))

	srv.RegisterNoTimeout(MethodUpdate, wrap(func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		evaluatedAtMs := store.nowMs()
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
			EvaluatedAtMs:       evaluatedAtMs,
		})
		if err != nil {
			return nil, err
		}
		return SingleResult{Reminder: *r}, nil
	}))

	srv.RegisterNoTimeout(MethodCancel, wrap(func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		evaluatedAtMs := store.nowMs()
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
			EvaluatedAtMs:       evaluatedAtMs,
		})
		if err != nil {
			return nil, err
		}
		return SingleResult{Reminder: *r}, nil
	}))
}

// RegisterIPC registers all 5 `reminder.*` IPC handlers onto srv and returns the Dispatcher.
func RegisterIPC(srv *ipc.Server, store *Store) *Dispatcher {
	d := NewDispatcher(store)
	d.Register(srv)
	return d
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

func parseReminderFlags(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) (exitCode int, ok bool) {
	// Route --help/-h usage text to stdout while keeping parse errors on stderr (0.3 Click parity, R14).
	for _, a := range args {
		if a == "--" {
			break
		}
		if a == "-h" || a == "--help" || a == "-help" {
			fs.SetOutput(stdout)
			fs.Usage()
			return 0, false
		}
	}
	fs.SetOutput(stderr)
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
			title := fs.String("title", "", "Required short description of what the Reminder is about.")
			messageID := fs.String("message-id", "", "Required full UUID of the local inbound anchor message.")
			delaySec := fs.Int("delay-seconds", 0, "Fire this many seconds from evaluation time.")
			fireAt := fs.String("fire-at", "", "Absolute ISO-8601 timestamp with offset.")
			repeat := fs.String("repeat", "", "Recurrence rule: every:15m | daily@09:00 | weekly:mon,fri@09:00.")
			tz := fs.String("tz", "", "IANA timezone for calendar recurrence.")
			if code, ok := parseReminderFlags(fs, args[1:], stdout, stderr); !ok {
				return code
			}
			params := ScheduleParams{
				Title:     *title,
				MessageID: *messageID,
			}
			fs.Visit(func(f *flag.Flag) {
				switch f.Name {
				case "delay-seconds":
					v := *delaySec
					params.DelaySeconds = &v
				case "fire-at":
					v := *fireAt
					params.FireAt = &v
				case "repeat":
					v := *repeat
					params.RepeatRule = &v
				case "tz":
					v := *tz
					params.Timezone = &v
				}
			})
			var res SingleResult
			if err := client.Call(ctx, MethodSchedule, params, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatScheduled(res.Reminder))
			return 0

		case "list":
			fs := flag.NewFlagSet("bcc reminder list", flag.ContinueOnError)
			all := fs.Bool("all", false, "Include canceled reminders.")
			status := fs.String("status", "", "Comma-separated statuses (scheduled,fired,canceled).")
			if code, ok := parseReminderFlags(fs, args[1:], stdout, stderr); !ok {
				return code
			}
			params := ListParams{All: *all}
			fs.Visit(func(f *flag.Flag) {
				if f.Name == "status" {
					v := *status
					params.Status = &v
				}
			})
			var res ListResult
			if err := client.Call(ctx, MethodList, params, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatList(res.Reminders))
			return 0

		case "snooze":
			fs := flag.NewFlagSet("bcc reminder snooze", flag.ContinueOnError)
			id := fs.String("id", "", "Reminder id (full UUID).")
			by := fs.String("by", "", "Snooze duration, e.g. 30m, 2h, 1d.")
			if code, ok := parseReminderFlags(fs, args[1:], stdout, stderr); !ok {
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
			id := fs.String("id", "", "Reminder id (full UUID).")
			fireAt := fs.String("fire-at", "", "New absolute next fire time.")
			inDur := fs.String("in", "", "New relative next fire time, e.g. 30m, 2h.")
			cadence := fs.String("cadence", "", "New recurrence rule.")
			title := fs.String("title", "", "New reminder title.")
			if code, ok := parseReminderFlags(fs, args[1:], stdout, stderr); !ok {
				return code
			}
			params := UpdateParams{ReminderID: *id}
			fs.Visit(func(f *flag.Flag) {
				switch f.Name {
				case "fire-at":
					v := *fireAt
					params.FireAt = &v
				case "in":
					v := *inDur
					params.In = &v
				case "cadence":
					v := *cadence
					params.Cadence = &v
				case "title":
					v := *title
					params.Title = &v
				}
			})
			var res SingleResult
			if err := client.Call(ctx, MethodUpdate, params, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, FormatMutation("updated", res.Reminder, true))
			return 0

		case "cancel":
			fs := flag.NewFlagSet("bcc reminder cancel", flag.ContinueOnError)
			id := fs.String("id", "", "Reminder id (full UUID).")
			if code, ok := parseReminderFlags(fs, args[1:], stdout, stderr); !ok {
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
