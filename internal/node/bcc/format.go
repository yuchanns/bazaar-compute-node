package bcc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"regexp"
	"strings"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

// QuoteJSONString formats s as a JSON string literal without HTML-escaping `<`, `>`, or `&`
// (matching Python's json.dumps in 0.3 templates).
func QuoteJSONString(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}

// FormatMessageTime formats a millisecond Unix timestamp in local time matching 0.3 `YYYY-MM-DD HH:MM:SS`.
func FormatMessageTime(ms int64) string {
	return time.UnixMilli(ms).Local().Format("2006-01-02 15:04:05")
}

// FormatSender renders `@handle(Name)` / `@id(Name)` / `@handle` / `@id` matching 0.3 sender.tpl.
func FormatSender(m conversation.Message) string {
	handle := strings.TrimSpace(strings.TrimPrefix(m.SenderHandle, "@"))
	id := strings.TrimSpace(m.SenderID)
	name := strings.TrimSpace(m.SenderName)

	var base string
	if handle != "" {
		base = "@" + handle
	} else if id != "" {
		base = "@" + id
	}
	if base == "" {
		return ""
	}
	if name != "" {
		return base + "(" + name + ")"
	}
	return base
}

// FormatAttachmentSuffix renders attachment status suffixes matching 0.3 attachment_suffix.tpl.
func FormatAttachmentSuffix(atts []conversation.Attachment) string {
	if len(atts) == 0 {
		return ""
	}
	noun := "attachments"
	if len(atts) == 1 {
		noun = "attachment"
	}
	parts := make([]string, 0, len(atts))
	for _, a := range atts {
		var meta strings.Builder
		if a.AttachmentID != "" {
			meta.WriteString("id:")
			meta.WriteString(a.AttachmentID)
			meta.WriteString(", ")
		}
		switch a.Status {
		case "ready":
			meta.WriteString("path:")
			meta.WriteString(a.LocalPath)
		case "downloading", "pending":
			meta.WriteString("state:")
			meta.WriteString(a.Status)
		default:
			meta.WriteString("state:failed, error:")
			meta.WriteString(a.ErrorReason)
		}
		parts = append(parts, fmt.Sprintf("%s (%s)", a.Filename, meta.String()))
	}
	return fmt.Sprintf(" [%d %s: %s]", len(atts), noun, strings.Join(parts, ", "))
}

// FormatCheckMessage renders one drained message matching 0.3 check_message.tpl.
func FormatCheckMessage(m conversation.Message) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[target=%s msg=%s time=%s type=%s",
		m.Target, m.ID, FormatMessageTime(m.CreatedAt), m.SenderType)
	if m.ReplyToID != "" {
		fmt.Fprintf(&b, " reply_to=%s", m.ReplyToID)
	}
	if m.EditOfID != "" {
		fmt.Fprintf(&b, " edit_of=%s", m.EditOfID)
	}
	b.WriteString("] ")
	if sender := FormatSender(m); sender != "" {
		b.WriteString(sender)
		b.WriteString(": ")
	}
	b.WriteString(m.Body)
	b.WriteString(FormatAttachmentSuffix(m.Attachments))

	if sysKind, _ := m.Metadata["system_message_kind"].(string); sysKind == "reminder" {
		if strings.Contains(m.Body, "\nNext iteration: ") {
			b.WriteString("\n(to snooze/update/cancel: bcc reminder --help)")
		} else {
			b.WriteString("\n(to snooze/cancel: bcc reminder --help)")
		}
		b.WriteString("\nRespond as appropriate. Complete all your work before stopping.")
		b.WriteString("\nReply in the channel or create/reply in a thread as appropriate; use each message's `target` and `msg` fields to choose the exact target.")
	} else if sysKind == "handoff" {
		srcTarget, _ := m.Metadata["system_message_source_target"].(string)
		srcMsgID, _ := m.Metadata["system_message_source_message_id"].(string)
		quotedTarget := QuoteJSONString(srcTarget)
		quotedMsg := QuoteJSONString(srcMsgID)
		fmt.Fprintf(&b, "\nTo understand why this message was sent, inspect the source context:\n  bcc message read --target %s --around %s", quotedTarget, quotedMsg)
		b.WriteString("\nIf you have no objection to why the message was sent, do not announce or explain the handoff, and do not repeat or respond to the referenced message; it has already been delivered. Continue only work already in progress in this conversation that is independent of that message; if there is none, stop.")
		b.WriteString("\nMention the handoff only when its reason is unclear, conflicts with the current conversation, or requires a decision.")
	}
	return b.String()
}

// FormatReadMessage renders one history/referenced message line matching 0.3 read_message.tpl.
func FormatReadMessage(m conversation.Message, index, count int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[%d/%d seq=%d msg=%s time=%s type=%s replyTarget=%s",
		index, count, m.Seq, m.ID, FormatMessageTime(m.CreatedAt), m.SenderType, m.Target)
	if m.ReplyToID != "" {
		fmt.Fprintf(&b, " replyTo=%s", m.ReplyToID)
	}
	if m.EditOfID != "" {
		fmt.Fprintf(&b, " editOf=%s", m.EditOfID)
	}
	b.WriteString("] ")
	if sender := FormatSender(m); sender != "" {
		b.WriteString(sender)
		b.WriteString(": ")
	}
	b.WriteString(m.Body)
	b.WriteString(FormatAttachmentSuffix(m.Attachments))
	return b.String()
}

// FormatCheck renders `bcc message check` output matching 0.3 check.tpl.
func FormatCheck(res *conversation.CheckResult) string {
	if res == nil || (len(res.Messages) == 0 && len(res.ReferencedMessages) == 0) {
		return "No more new messages."
	}
	var b strings.Builder
	if len(res.ReferencedMessages) > 0 {
		fmt.Fprintf(&b, "Referenced messages: %d", len(res.ReferencedMessages))
		for i, ref := range res.ReferencedMessages {
			b.WriteByte('\n')
			b.WriteString(FormatReadMessage(ref, i+1, len(res.ReferencedMessages)))
		}
		b.WriteString("\nNew messages:")
	}
	for i, msg := range res.Messages {
		if i > 0 || len(res.ReferencedMessages) > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(FormatCheckMessage(msg))
	}
	return b.String()
}

// FormatRead renders `bcc message read` output matching 0.3 read.tpl.
func FormatRead(res *conversation.ReadResult) string {
	if res == nil {
		return "Read window: 0 returned, seq none-none, oldest to newest."
	}
	var b strings.Builder
	if len(res.Messages) > 0 {
		fmt.Fprintf(&b, "Read window: %d returned, seq %d-%d, oldest to newest.", len(res.Messages), res.FirstSeq, res.LastSeq)
	} else {
		b.WriteString("Read window: 0 returned, seq none-none, oldest to newest.")
	}
	if len(res.ReferencedMessages) > 0 {
		fmt.Fprintf(&b, "\nReferenced messages: %d", len(res.ReferencedMessages))
		for i, ref := range res.ReferencedMessages {
			b.WriteByte('\n')
			b.WriteString(FormatReadMessage(ref, i+1, len(res.ReferencedMessages)))
		}
		b.WriteString("\nWindow messages:")
	}
	for i, m := range res.Messages {
		b.WriteByte('\n')
		b.WriteString(FormatReadMessage(m, i+1, len(res.Messages)))
	}
	return b.String()
}

// FormatFreshnessHold renders a send freshness hold matching 0.3 freshness_hold.tpl.
func FormatFreshnessHold(h *conversation.FreshnessHold) string {
	if h == nil {
		return ""
	}
	noun := "messages"
	if h.NewerTotal == 1 {
		noun = "message"
	}
	shown := len(h.Messages)
	seqRange := "none-none"
	if shown > 0 {
		seqRange = fmt.Sprintf("%d-%d", h.Messages[0].Seq, h.Messages[shown-1].Seq)
	}
	olderNote := "No older unreviewed messages."
	if h.NewerTotal > shown {
		olderNote = "Older unreviewed messages are omitted."
	}
	quotedTarget := QuoteJSONString(h.Target)

	var b strings.Builder
	fmt.Fprintf(&b, "Unreviewed synced context for this target: %d %s.\n", h.NewerTotal, noun)
	b.WriteString("Your message has been saved as a draft. Review this target's synced context before sending.\n\n")
	fmt.Fprintf(&b, "Read window: %d returned, seq %s, oldest to newest. %s No newer unreviewed messages.\n\n", shown, seqRange, olderNote)
	if len(h.ReferencedMessages) > 0 {
		fmt.Fprintf(&b, "Referenced messages: %d\n", len(h.ReferencedMessages))
		for i, ref := range h.ReferencedMessages {
			b.WriteString(FormatReadMessage(ref, i+1, len(h.ReferencedMessages)))
			b.WriteByte('\n')
		}
		b.WriteString("Window messages:\n")
	}
	for i, m := range h.Messages {
		b.WriteString(FormatReadMessage(m, i+1, shown))
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "\nEnd of window: %d/%d shown.\n\n", shown, h.NewerTotal)
	b.WriteString("To update the draft, send revised content normally:\n")
	fmt.Fprintf(&b, "  bcc message send --target %s <<'BCCMSG'\n  revised message\n  BCCMSG\n", quotedTarget)
	b.WriteString("To send the current draft unchanged:\n")
	fmt.Fprintf(&b, "  bcc message send --send-draft --target %s\n", quotedTarget)
	b.WriteString("You can also choose not to send anything.")
	return b.String()
}

// FormatSendOutcome renders `bcc message send` text matching 0.3 send_result.tpl / freshness_hold.tpl.
func FormatSendOutcome(o *conversation.SendOutcome) string {
	if o == nil {
		return ""
	}
	if o.FreshnessHold != nil {
		return FormatFreshnessHold(o.FreshnessHold)
	}
	if o.Status == conversation.DeliveryQueued {
		return fmt.Sprintf("Message queued to %s. Message ID: %s", o.Target, o.MessageID)
	}
	return fmt.Sprintf("Message sent to %s. Message ID: %s", o.Target, o.MessageID)
}

// FormatInboxCheck renders `bcc inbox check` output matching 0.3 inbox_check.tpl.
func FormatInboxCheck(targets []conversation.PendingTarget) string {
	if len(targets) == 0 {
		return "No pending inbox targets."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Pending inbox targets: %d.", len(targets))
	for _, t := range targets {
		fmt.Fprintf(&b, "\n[target=%s pending=%d latest-msg=%s]", t.Target, t.PendingCount, t.LatestMsgID)
	}
	return b.String()
}

// FormatUnfollow renders `bcc thread unfollow` output matching 0.3 unfollow.tpl.
func FormatUnfollow(res *conversation.UnfollowResult) string {
	if res == nil {
		return ""
	}
	if res.Changed {
		return fmt.Sprintf("Thread unfollowed: %s", res.Target)
	}
	return fmt.Sprintf("Thread was already unfollowed: %s", res.Target)
}

var (
	reSearchTags   = regexp.MustCompile(`(?i)</?(?:result|preview|match)\b[^>]*>|<omit\s*/>`)
	reSearchDM     = regexp.MustCompile(`\bdm:@([A-Za-z0-9][A-Za-z0-9_-]*)`)
	reSearchTask   = regexp.MustCompile(`\btask #([0-9]+)\b`)
	reSearchAt     = regexp.MustCompile(`(^|[\n\s(\[{\"'` + "`" + `;])@([A-Za-z0-9][A-Za-z0-9_-]*)`)
	reSearchHash   = regexp.MustCompile(`(^|[\n\s(\[{\"'` + "`" + `;])#([A-Za-z][A-Za-z0-9_-]*)`)
)

func sanitizeSearchText(text string, rewriteRefs bool) string {
	text = reSearchTags.ReplaceAllStringFunc(text, func(m string) string {
		return strings.ReplaceAll(strings.ReplaceAll(html.EscapeString(m), "&#34;", `"`), "&#39;", "'")
	})
	if !rewriteRefs {
		return text
	}
	text = reSearchDM.ReplaceAllString(text, "dm:user:$1")
	text = reSearchTask.ReplaceAllString(text, "task:$1")
	text = reSearchAt.ReplaceAllString(text, "${1}user:$2")
	text = reSearchHash.ReplaceAllString(text, "${1}channel:$2")
	return text
}

// FormatSearch renders `bcc message search` output matching 0.3 search.tpl & _format.py.
func FormatSearch(res *conversation.SearchResult) string {
	if res == nil {
		return "No search results.\nSearch: shown=0 offset=0 sort=time has_more=false"
	}
	shown := len(res.Hits)
	var b strings.Builder
	if shown > 0 {
		plural := "s"
		if shown == 1 {
			plural = ""
		}
		if res.Query != "" {
			fmt.Fprintf(&b, "Search results for: %q (%d result%s)\n\n", res.Query, shown, plural)
		} else {
			fmt.Fprintf(&b, "Filtered message results (%d result%s)\n\n", shown, plural)
		}
		for _, hit := range res.Hits {
			ts := time.UnixMilli(hit.AtMs).Local()
			sender := "unknown"
			if hit.IsOutbound {
				sender = "self"
			} else if hit.SenderHandle != "" {
				sender = hit.SenderHandle
			} else if hit.SenderID != "" {
				sender = hit.SenderID
			}
			var preview strings.Builder
			for _, p := range hit.Parts {
				escaped := sanitizeSearchText(p.Text, true)
				if p.Matched {
					preview.WriteString("<match>")
					preview.WriteString(escaped)
					preview.WriteString("</match>")
				} else {
					preview.WriteString(escaped)
				}
			}
			fmt.Fprintf(&b, "<result ref=\"msg:%s\">\nSource: %s\nSender: %s (%s)\nTime: %s\n\n<preview>\n%s\n</preview>\n</result>\n\n",
				hit.MessageID,
				sanitizeSearchText(hit.Target, false),
				sanitizeSearchText(sender, true),
				hit.SenderType,
				ts.Format("2006-01-02 15:04:05 -07:00"),
				preview.String(),
			)
		}
		b.WriteString("If a result may be relevant but its preview is not enough, read the surrounding context for that result before answering.\n")
	} else {
		b.WriteString("No search results.\n")
	}
	hasMore := "false"
	if res.HasMore {
		hasMore = "true"
	}
	fmt.Fprintf(&b, "Search: shown=%d offset=%d sort=%s has_more=%s", shown, res.Offset, res.Sort, hasMore)
	if res.NextOffset != nil {
		fmt.Fprintf(&b, " next_offset=%d", *res.NextOffset)
	}
	return b.String()
}

// FormatError renders handled errors to stderr matching 0.3 error.tpl:
//
//	Error: <message>
//	Code: <code>
//	Draft saved: yes         (when applicable)
//	Next action: <hint>      (when applicable)
func FormatError(err error) string {
	if err == nil {
		return ""
	}
	var (
		msg        = err.Error()
		code       = "COMMAND_FAILED"
		draftSaved bool
		nextAction string
	)
	var rpcErr *ipc.RPCError
	var cmdErr *conversation.CommandError
	switch {
	case errors.As(err, &rpcErr):
		msg = rpcErr.Message
		if rpcErr.Code != "" {
			code = rpcErr.Code
		}
		draftSaved = rpcErr.DraftSaved
		nextAction = rpcErr.NextAction
	case errors.As(err, &cmdErr):
		msg = cmdErr.Message
		if cmdErr.Code != "" {
			code = cmdErr.Code
		}
		draftSaved = cmdErr.DraftSaved
		nextAction = cmdErr.NextAction
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Error: %s\nCode: %s", msg, code)
	if draftSaved {
		b.WriteString("\nDraft saved: yes")
	}
	if strings.TrimSpace(nextAction) != "" {
		fmt.Fprintf(&b, "\nNext action: %s", nextAction)
	}
	return b.String()
}
