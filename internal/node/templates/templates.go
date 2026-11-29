package templates

import (
	"bytes"
	"cmp"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/template"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
)

//go:embed developer_instructions.tmpl
var developerInstructionsSource string

//go:embed inbox_notice.tmpl
var inboxNoticeSource string

var (
	devInstructionsTmpl = template.Must(template.New("developer_instructions").Parse(strings.ReplaceAll(developerInstructionsSource, "\r\n", "\n")))
	inboxNoticeTmpl     = template.Must(template.New("inbox_notice").Parse(strings.ReplaceAll(inboxNoticeSource, "\r\n", "\n")))
)

// ApprovalNoPersonReason matches 0.3 approval_no_person.tpl verbatim.
const ApprovalNoPersonReason = "No person can approve tool use here. Explain in your reply."

// DeveloperInstructionContext supplies values for rendering the 0.3-parity agent system instructions.
type DeveloperInstructionContext struct {
	AgentName string
	BotNames  []string
	AgentID   string
	Workspace string
	Mode      string
}

type developerInstructionData struct {
	AgentName  string
	BotNames   []string
	LastBotIdx int
	AgentID    string
	Workspace  string
	Mode       string
}

// RenderDeveloperInstructions renders the full 212-line 0.3 developer_instructions prompt.
func RenderDeveloperInstructions(ctx DeveloperInstructionContext) (string, error) {
	agentName := sanitizeSingleLine(ctx.AgentName)
	if agentName == "" {
		return "", errors.New("templates: agentName must be a non-empty single line")
	}
	workspace := sanitizeSingleLine(ctx.Workspace)
	if workspace == "" {
		return "", errors.New("templates: workspace must be a non-empty single line")
	}
	mode := strings.TrimSpace(ctx.Mode)
	if mode == "" {
		mode = config.ModeSession
	}
	bots := make([]string, 0, len(ctx.BotNames))
	seen := make(map[string]struct{}, len(ctx.BotNames))
	for _, b := range ctx.BotNames {
		b = sanitizeSingleLine(b)
		if b == "" {
			continue
		}
		if _, dup := seen[b]; dup {
			continue
		}
		seen[b] = struct{}{}
		bots = append(bots, b)
	}
	data := developerInstructionData{
		AgentName:  agentName,
		BotNames:   bots,
		LastBotIdx: len(bots) - 1,
		AgentID:    sanitizeSingleLine(ctx.AgentID),
		Workspace:  workspace,
		Mode:       mode,
	}
	var buf bytes.Buffer
	if err := devInstructionsTmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("templates: render developer instructions: %w", err)
	}
	return buf.String(), nil
}

// InboxNoticeMessage carries the minimal per-message metadata needed to build a content-free inbox notice.
type InboxNoticeMessage struct {
	MessageID     string
	Seq           int64
	Target        string
	TargetKind    string // dm | group | thread
	SenderLabel   string
	MentionsAgent bool
	Threaded      bool
}

// InboxNoticeMessageFromConversation converts a persisted conversation.Message into an InboxNoticeMessage.
func InboxNoticeMessageFromConversation(m conversation.Message, kind string) InboxNoticeMessage {
	sender := strings.TrimSpace(strings.TrimPrefix(m.SenderHandle, "@"))
	if sender == "" {
		sender = strings.TrimSpace(m.SenderID)
	}
	if sender == "" {
		sender = strings.TrimSpace(m.SenderName)
	}
	threaded := kind == conversation.KindThread
	if raw, ok := m.Metadata["threaded"].(bool); ok && raw {
		threaded = true
	}
	return InboxNoticeMessage{
		MessageID:     m.ID,
		Seq:           m.Seq,
		Target:        m.Target,
		TargetKind:    kind,
		SenderLabel:   sender,
		MentionsAgent: m.MentionsAgent,
		Threaded:      threaded,
	}
}

// InboxNoticeInput configures a content-free inbox notice rendered for turn start or in-flight steering.
type InboxNoticeInput struct {
	Messages                []InboxNoticeMessage
	TotalUnreadCount        int
	ClosingBracketOnOwnLine bool
	Notices                 []string
}

type inboxNoticeRow struct {
	latestSeq    int64
	Target       string
	PendingCount int
	FirstID      string
	LatestSender string
	LatestID     string
	Flags        []string
}

type inboxNoticeData struct {
	TotalUnreadCount        int
	Rows                    []inboxNoticeRow
	Notices                 []string
	ClosingBracketOnOwnLine bool
}

// RenderInboxNotice renders a content-free inbox update matching 0.3 notice.py + inbox_notice.tpl.
func RenderInboxNotice(in InboxNoticeInput) (string, error) {
	if len(in.Messages) == 0 {
		return "", errors.New("templates: inbox notice requires at least one changed message")
	}
	total := in.TotalUnreadCount
	if total < len(in.Messages) {
		return "", errors.New("templates: total unread count cannot be smaller than changed messages")
	}

	buckets := make(map[string][]InboxNoticeMessage)
	for _, m := range in.Messages {
		buckets[m.Target] = append(buckets[m.Target], m)
	}

	rows := make([]inboxNoticeRow, 0, len(buckets))
	for target, changed := range buckets {
		slices.SortFunc(changed, func(a, b InboxNoticeMessage) int {
			if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
				return c
			}
			return strings.Compare(a.MessageID, b.MessageID)
		})
		first := changed[0]
		latest := changed[len(changed)-1]

		flagSet := make(map[string]struct{})
		for _, m := range changed {
			if m.TargetKind == conversation.KindDM {
				flagSet["dm"] = struct{}{}
			}
			if m.MentionsAgent {
				flagSet["mention"] = struct{}{}
			}
			if m.Threaded {
				flagSet["thread"] = struct{}{}
			}
		}
		flags := make([]string, 0, len(flagSet))
		for f := range flagSet {
			flags = append(flags, f)
		}
		slices.Sort(flags)

		rows = append(rows, inboxNoticeRow{
			latestSeq:    latest.Seq,
			Target:       target,
			PendingCount: len(changed),
			FirstID:      shortNoticeID(sanitizeSingleLine(first.MessageID)),
			LatestSender: strings.TrimSpace(strings.TrimPrefix(latest.SenderLabel, "@")),
			LatestID:     shortNoticeID(sanitizeSingleLine(latest.MessageID)),
			Flags:        flags,
		})
	}

	slices.SortFunc(rows, func(a, b inboxNoticeRow) int {
		if c := cmp.Compare(b.latestSeq, a.latestSeq); c != 0 {
			return c
		}
		return strings.Compare(a.Target, b.Target)
	})

	var notices []string
	for _, n := range in.Notices {
		if s := strings.TrimSpace(n); s != "" {
			notices = append(notices, s)
		}
	}

	var buf bytes.Buffer
	if err := inboxNoticeTmpl.Execute(&buf, inboxNoticeData{
		TotalUnreadCount:        total,
		Rows:                    rows,
		Notices:                 notices,
		ClosingBracketOnOwnLine: in.ClosingBracketOnOwnLine,
	}); err != nil {
		return "", fmt.Errorf("templates: render inbox notice: %w", err)
	}
	return buf.String(), nil
}

// RenderRuntimeFailed renders the user-facing error notice matching 0.3 runtime_failed.tpl.
func RenderRuntimeFailed(errText string, unknown bool) string {
	errText = strings.TrimSpace(errText)
	if errText == "" {
		errText = "internal"
	}
	if unknown {
		return "Execution status is unknown: " + errText
	}
	return "Execution failed: " + errText
}

func shortNoticeID(s string) string {
	r := []rune(s)
	if len(r) > 8 {
		return string(r[:8])
	}
	return s
}

func sanitizeSingleLine(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}
