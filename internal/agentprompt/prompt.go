// Package agentprompt renders agent instruction, inbox notice, approval, and
// failure templates using Go's text/template and exposes them to Lua via bcn.agent.core.
package agentprompt

import (
	"bytes"
	"cmp"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"text/template"
	"time"
)

//go:embed templates/*
var templateFS embed.FS

var (
	templates, templateSizes = mustParseTemplates()
)

func mustParseTemplates() (*template.Template, map[string]int) {
	root := template.New("").Option("missingkey=error")
	sizes := make(map[string]int)
	entries, err := fs.ReadDir(templateFS, "templates")
	if err != nil {
		panic(fmt.Errorf("agentprompt: read templates: %w", err))
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		raw, err := fs.ReadFile(templateFS, path.Join("templates", name))
		if err != nil {
			panic(fmt.Errorf("agentprompt: read template %s: %w", name, err))
		}
		// Normalize CRLF checkouts on Windows so rendered output uses LF consistently.
		src := strings.ReplaceAll(string(raw), "\r\n", "\n")
		sizes[name] = len(src)
		if _, err := root.New(name).Parse(src); err != nil {
			panic(fmt.Errorf("agentprompt: parse template %s: %w", name, err))
		}
	}
	return root, sizes
}

// DeveloperInstructionInput holds the parameters for developer_instructions.md.
type DeveloperInstructionInput struct {
	AgentName string
	BotNames  []string
	AgentID   string
	Workspace string
	Mode      string
}

type developerInstructionView struct {
	AgentName string
	BotNames  []string
	BotPrefix string
	Workspace string
	Mode      string
}

func validateLine(field, value string) error {
	if value == "" || strings.ContainsAny(value, "\r\n") {
		return fmt.Errorf("%s must be a non-empty single line", field)
	}
	return nil
}

func joinBotNames(names []string) string {
	switch len(names) {
	case 0:
		return ""
	case 1:
		return names[0]
	default:
		return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
}

// RenderDeveloperInstructions renders developer_instructions.md.
func RenderDeveloperInstructions(in DeveloperInstructionInput) (string, error) {
	b, err := renderDeveloperInstructionsBytes(in)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func renderDeveloperInstructionsBytes(in DeveloperInstructionInput) ([]byte, error) {
	if err := validateLine("agent_name", in.AgentName); err != nil {
		return nil, err
	}
	if err := validateLine("agent_id", in.AgentID); err != nil {
		return nil, err
	}
	if err := validateLine("workspace", in.Workspace); err != nil {
		return nil, err
	}
	for _, name := range in.BotNames {
		if err := validateLine("bot_names", name); err != nil {
			return nil, err
		}
	}
	mode := in.Mode
	if mode == "" {
		mode = "session"
	}
	if !slices.Contains([]string{"session", "dangerous_individual"}, mode) {
		return nil, fmt.Errorf("invalid agent mode: %q", mode)
	}
	return renderBytes("developer_instructions.md", developerInstructionView{
		AgentName: in.AgentName,
		BotNames:  in.BotNames,
		BotPrefix: joinBotNames(in.BotNames),
		Workspace: in.Workspace,
		Mode:      mode,
	})
}

// NoticeMessage is the subset of a message needed to build an inbox notice.
type NoticeMessage struct {
	Target        string
	Seq           int64
	ReceivedAtMs  int64
	MessageID     string
	TargetKind    string
	MentionsAgent bool
	Threaded      bool
	HasSender     bool
	SenderLabel   string
}

type noticeRow struct {
	Target          string
	PendingCount    int
	FirstID         string
	HasLatestSender bool
	LatestSender    string
	LatestID        string
	Flags           []string
	latestAtMs      int64
	latestSeq       int64
}

type inboxNoticeView struct {
	TotalUnreadCount        int64
	Rows                    []noticeRow
	Notices                 []string
	ClosingBracketOnOwnLine bool
}

// RenderInboxNotice renders inbox_notice.tpl with target grouping, sorting,
// short message IDs, flags, and optional host-supplied notices.
func RenderInboxNotice(
	messages []NoticeMessage,
	totalUnreadCount int64,
	closingBracketOnOwnLine bool,
	notices []string,
) (string, error) {
	b, err := renderInboxNoticeBytes(messages, totalUnreadCount, closingBracketOnOwnLine, notices)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func renderInboxNoticeBytes(
	messages []NoticeMessage,
	totalUnreadCount int64,
	closingBracketOnOwnLine bool,
	notices []string,
) ([]byte, error) {
	if len(messages) == 0 {
		return nil, errors.New("inbox notice requires at least one changed message")
	}
	if totalUnreadCount < int64(len(messages)) {
		return nil, errors.New("total unread count cannot be smaller than changed messages")
	}
	buckets := map[string][]NoticeMessage{}
	var order []string
	for _, m := range messages {
		if _, exists := buckets[m.Target]; !exists {
			order = append(order, m.Target)
		}
		buckets[m.Target] = append(buckets[m.Target], m)
	}
	rows := make([]noticeRow, 0, len(buckets))
	for _, target := range order {
		ordered := slices.Clone(buckets[target])
		slices.SortFunc(ordered, func(a, b NoticeMessage) int {
			if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
				return c
			}
			return cmp.Compare(a.MessageID, b.MessageID)
		})
		first := ordered[0]
		latest := ordered[len(ordered)-1]
		flagSet := map[string]bool{}
		for _, m := range ordered {
			if m.TargetKind == "dm" {
				flagSet["dm"] = true
			}
			if m.MentionsAgent {
				flagSet["mention"] = true
			}
			if m.Threaded {
				flagSet["thread"] = true
			}
		}
		flags := make([]string, 0, len(flagSet))
		for flag := range flagSet {
			flags = append(flags, flag)
		}
		slices.Sort(flags)
		rows = append(rows, noticeRow{
			Target:          target,
			PendingCount:    len(ordered),
			FirstID:         shortID(first.MessageID),
			HasLatestSender: latest.HasSender,
			LatestSender:    latest.SenderLabel,
			LatestID:        shortID(latest.MessageID),
			Flags:           flags,
			latestAtMs:      latest.ReceivedAtMs,
			latestSeq:       latest.Seq,
		})
	}
	slices.SortFunc(rows, func(a, b noticeRow) int {
		if c := cmp.Compare(b.latestAtMs, a.latestAtMs); c != 0 {
			return c
		}
		if c := cmp.Compare(b.latestSeq, a.latestSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.Target, b.Target)
	})
	var filtered []string
	for _, n := range notices {
		if s := strings.TrimSpace(n); s != "" {
			filtered = append(filtered, s)
		}
	}
	return renderBytes("inbox_notice.tpl", inboxNoticeView{
		TotalUnreadCount:        totalUnreadCount,
		Rows:                    rows,
		Notices:                 filtered,
		ClosingBracketOnOwnLine: closingBracketOnOwnLine,
	})
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}

// RenderRuntimeFailed renders runtime_failed.tpl.
func RenderRuntimeFailed(errText string, unknown bool) (string, error) {
	return render("runtime_failed.tpl", struct {
		Error   string
		Unknown bool
	}{Error: errText, Unknown: unknown})
}

// RenderApprovalNoPerson renders approval_no_person.tpl.
func RenderApprovalNoPerson() (string, error) {
	return render("approval_no_person.tpl", nil)
}

// LocalDayBounds returns YYYY-MM-DD and the local midnight [startMs, endMs)
// bounds containing ms in loc (or time.Local). Using time.Date(y, m, d+1, ...)
// stays exact across 23h/25h DST transitions.
func LocalDayBounds(ms int64, loc *time.Location) (day string, startMs, endMs int64) {
	if loc == nil {
		loc = time.Local
	}
	t := time.UnixMilli(ms).In(loc)
	y, m, d := t.Date()
	start := time.Date(y, m, d, 0, 0, 0, 0, loc)
	end := time.Date(y, m, d+1, 0, 0, 0, 0, loc)
	return start.Format("2006-01-02"), start.UnixMilli(), end.UnixMilli()
}

// LocalDay formats ms (Unix epoch milliseconds) as YYYY-MM-DD in loc (or time.Local).
func LocalDay(ms int64, loc *time.Location) string {
	day, _, _ := LocalDayBounds(ms, loc)
	return day
}

func renderBytes(name string, data any) ([]byte, error) {
	var buf bytes.Buffer
	if sz := templateSizes[name]; sz > 0 {
		buf.Grow(sz + 256)
	}
	if err := templates.ExecuteTemplate(&buf, name, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func render(name string, data any) (string, error) {
	b, err := renderBytes(name, data)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
