package bcc

import (
	"encoding/json/v2"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type errorView struct {
	Message    string
	Code       string
	DraftSaved bool
	NextAction string
}

type senderView struct {
	Name        string
	ID          string
	DisplayName string
}

type attachmentView struct {
	Name         string
	AttachmentID string
	State        string
	Path         string
	Error        string
}

type attachmentSuffixView struct {
	Attachments []attachmentView
}

type checkMessageView struct {
	Target            string
	MessageID         string
	Timestamp         string
	SenderKind        string
	ReplyTo           string
	EditOf            string
	Sender            string
	Body              string
	AttachmentSuffix  string
	SystemMessageKind string
	Repeats           bool
}

type readMessageView struct {
	Index            int
	Count            int
	Seq              int64
	MessageID        string
	Timestamp        string
	SenderKind       string
	Target           string
	ReplyTo          string
	EditOf           string
	Sender           string
	Body             string
	AttachmentSuffix string
}

type inboxTargetView struct {
	Target    string
	Pending   int64
	LatestMsg string
}

type inboxCheckView struct {
	Targets []inboxTargetView
}

type checkView struct {
	ReferencedLines []string
	MessageLines    []string
}

type readView struct {
	Shown           int
	FirstSeq        int64
	LastSeq         int64
	ReferencedLines []string
	MessageLines    []string
}

type searchPartView struct {
	Text    string
	Matched bool
}

type searchMessageView struct {
	MessageID  string
	Source     string
	Sender     string
	SenderKind string
	Timestamp  string
	Parts      []searchPartView
}

type searchView struct {
	Query         string
	Shown         int64
	Offset        int64
	Sort          string
	HasMore       bool
	HasNextOffset bool
	NextOffset    int64
	Messages      []searchMessageView
}

type sendResultView struct {
	DeliveryState string
	Target        string
	MessageID     string
}

type unfollowView struct {
	Changed bool
	Target  string
}

type freshnessHoldView struct {
	Total           int64
	Shown           int64
	FirstSeq        int64
	LastSeq         int64
	ReferencedLines []string
	MessageLines    []string
	Target          string
}

type reminderScheduleView struct {
	ReminderID string
	RepeatRule string
	Title      string
	NextFire   string
}

type reminderListItemView struct {
	ReminderID string
	State      string
	RepeatRule string
	Timestamp  string
	Title      string
	Anchor     string
}

type reminderListView struct {
	Reminders []reminderListItemView
}

type reminderMutationView struct {
	Verb       string
	ReminderID string
	NextFire   string
}

// FormatError renders 0.3's error.tpl (without trailing newline).
func FormatError(message, code string, draftSaved bool, nextAction string) string {
	return renderTemplate("error.tpl", errorView{
		Message:    message,
		Code:       code,
		DraftSaved: draftSaved,
		NextAction: nextAction,
	})
}

// FormatMessageTime formats a millisecond Unix timestamp in loc as YYYY-MM-DD HH:MM:SS.
func FormatMessageTime(ms int64, loc *time.Location) string {
	if loc == nil {
		loc = time.Local
	}
	return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04:05")
}

// FormatSearchTime formats a millisecond Unix timestamp in loc as YYYY-MM-DD HH:MM:SS ±HH:MM.
func FormatSearchTime(ms int64, loc *time.Location) string {
	if loc == nil {
		loc = time.Local
	}
	return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04:05 -07:00")
}

func messageTimestamp(msg map[string]any) (int64, error) {
	for _, key := range []string{"provider_time_ms", "received_at_ms", "created_at_ms"} {
		if v, ok := int64Val(msg[key]); ok {
			return v, nil
		}
	}
	return 0, fmt.Errorf("message has no display timestamp")
}

func formatSender(v any) string {
	m := mapVal(v)
	if m == nil {
		return ""
	}
	return renderTemplate("sender.tpl", senderView{
		Name:        strVal(m["name"]),
		ID:          strVal(m["id"]),
		DisplayName: strVal(m["display_name"]),
	})
}

func formatAttachmentSuffix(v any) string {
	items := listVal(v)
	if len(items) == 0 {
		return ""
	}
	views := make([]attachmentView, 0, len(items))
	for _, raw := range items {
		a := mapVal(raw)
		views = append(views, attachmentView{
			Name:         strVal(a["name"]),
			AttachmentID: strVal(a["attachment_id"]),
			State:        strVal(a["state"]),
			Path:         strVal(a["relative_path"]),
			Error:        strVal(a["error"]),
		})
	}
	return renderTemplate("attachment_suffix.tpl", attachmentSuffixView{Attachments: views})
}

// FormatCheckMessage renders 0.3's check_message.tpl.
func FormatCheckMessage(msg map[string]any, loc *time.Location) string {
	ts, _ := messageTimestamp(msg)
	body := strVal(msg["body"])
	return renderTemplate("check_message.tpl", checkMessageView{
		Target:            strVal(msg["target"]),
		MessageID:         strVal(msg["message_id"]),
		Timestamp:         FormatMessageTime(ts, loc),
		SenderKind:        strVal(msg["sender_kind"]),
		ReplyTo:           strVal(msg["reply_to_message_id"]),
		EditOf:            strVal(msg["edit_of_message_id"]),
		Sender:            formatSender(msg["sender"]),
		Body:              body,
		AttachmentSuffix:  formatAttachmentSuffix(msg["attachments"]),
		SystemMessageKind: strVal(msg["system_message_kind"]),
		Repeats:           strings.Contains(body, "\nNext iteration: "),
	})
}

// FormatReadMessage renders 0.3's read_message.tpl.
func FormatReadMessage(msg map[string]any, index, count int, loc *time.Location) string {
	ts, _ := messageTimestamp(msg)
	seq, _ := int64Val(msg["seq"])
	return renderTemplate("read_message.tpl", readMessageView{
		Index:            index,
		Count:            count,
		Seq:              seq,
		MessageID:        strVal(msg["message_id"]),
		Timestamp:        FormatMessageTime(ts, loc),
		SenderKind:       strVal(msg["sender_kind"]),
		Target:           strVal(msg["target"]),
		ReplyTo:          strVal(msg["reply_to_message_id"]),
		EditOf:           strVal(msg["edit_of_message_id"]),
		Sender:           formatSender(msg["sender"]),
		Body:             strVal(msg["body"]),
		AttachmentSuffix: formatAttachmentSuffix(msg["attachments"]),
	})
}

// FormatInboxCheck renders 0.3's inbox_check.tpl.
func FormatInboxCheck(result map[string]any) string {
	rawTargets := listVal(result["targets"])
	targets := make([]inboxTargetView, 0, len(rawTargets))
	for _, raw := range rawTargets {
		t := mapVal(raw)
		pending, _ := int64Val(t["pending_count"])
		latest := "None"
		if s := strVal(t["latest_message_id"]); s != "" {
			latest = s
		}
		targets = append(targets, inboxTargetView{
			Target:    strVal(t["target"]),
			Pending:   pending,
			LatestMsg: latest,
		})
	}
	return renderTemplate("inbox_check.tpl", inboxCheckView{Targets: targets})
}

// FormatCheck renders 0.3's check.tpl.
func FormatCheck(result map[string]any, loc *time.Location) string {
	msgs := listVal(result["messages"])
	refs := listVal(result["referenced_messages"])
	refLines := make([]string, 0, len(refs))
	for i, raw := range refs {
		refLines = append(refLines, FormatReadMessage(mapVal(raw), i+1, len(refs), loc))
	}
	msgLines := make([]string, 0, len(msgs))
	for _, raw := range msgs {
		msgLines = append(msgLines, FormatCheckMessage(mapVal(raw), loc))
	}
	return renderTemplate("check.tpl", checkView{
		ReferencedLines: refLines,
		MessageLines:    msgLines,
	})
}

// FormatRead renders 0.3's read.tpl.
func FormatRead(result map[string]any, loc *time.Location) string {
	msgs := listVal(result["messages"])
	refs := listVal(result["referenced_messages"])
	first, _ := int64Val(result["first_seq"])
	last, _ := int64Val(result["last_seq"])
	refLines := make([]string, 0, len(refs))
	for i, raw := range refs {
		refLines = append(refLines, FormatReadMessage(mapVal(raw), i+1, len(refs), loc))
	}
	msgLines := make([]string, 0, len(msgs))
	for i, raw := range msgs {
		msgLines = append(msgLines, FormatReadMessage(mapVal(raw), i+1, len(msgs), loc))
	}
	return renderTemplate("read.tpl", readView{
		Shown:           len(msgs),
		FirstSeq:        first,
		LastSeq:         last,
		ReferencedLines: refLines,
		MessageLines:    msgLines,
	})
}

var (
	searchTagRE     = regexp.MustCompile(`(?i)</?(?:result|preview|match)\b[^>]*>|<omit\s*/>`)
	searchDMRE      = regexp.MustCompile(`\bdm:@([A-Za-z0-9][A-Za-z0-9_-]*)`)
	searchTaskRE    = regexp.MustCompile(`\btask #([0-9]+)\b`)
	searchUserRE    = regexp.MustCompile("(^|[\\n\\s(\\[{\"'`;])@([A-Za-z0-9][A-Za-z0-9_-]*)")
	searchChannelRE = regexp.MustCompile("(^|[\\n\\s(\\[{\"'`;])#([A-Za-z][A-Za-z0-9_-]*)")
)

func escapeSearchTag(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
	return r.Replace(s)
}

func searchText(text string, references bool) string {
	text = searchTagRE.ReplaceAllStringFunc(text, escapeSearchTag)
	if !references {
		return text
	}
	text = searchDMRE.ReplaceAllString(text, "dm:user:$1")
	text = searchTaskRE.ReplaceAllString(text, "task:$1")
	text = searchUserRE.ReplaceAllString(text, "${1}user:${2}")
	return searchChannelRE.ReplaceAllString(text, "${1}channel:${2}")
}

// FormatSearch renders 0.3's search.tpl.
func FormatSearch(result map[string]any, loc *time.Location) string {
	rawMsgs := listVal(result["messages"])
	shown, _ := int64Val(result["shown"])
	offset, _ := int64Val(result["offset"])
	nextOffset, hasNextOffset := int64Val(result["next_offset"])
	msgs := make([]searchMessageView, 0, len(rawMsgs))
	for _, raw := range rawMsgs {
		m := mapVal(raw)
		atMs, _ := int64Val(m["at_ms"])
		senderLabel := "unknown"
		if strVal(m["direction"]) == "outbound" {
			senderLabel = "self"
		} else if s := mapVal(m["sender"]); s != nil {
			if name := strVal(s["name"]); name != "" {
				senderLabel = name
			} else if id := strVal(s["id"]); id != "" {
				senderLabel = id
			}
		}
		rawParts := listVal(m["parts"])
		parts := make([]searchPartView, 0, len(rawParts))
		for _, p := range rawParts {
			pair := listVal(p)
			if len(pair) < 2 {
				continue
			}
			parts = append(parts, searchPartView{
				Text:    searchText(strVal(pair[0]), true),
				Matched: boolVal(pair[1]),
			})
		}
		msgs = append(msgs, searchMessageView{
			MessageID:  strVal(m["message_id"]),
			Source:     searchText(strVal(m["target"]), false),
			Sender:     searchText(senderLabel, true),
			SenderKind: strVal(m["sender_kind"]),
			Timestamp:  FormatSearchTime(atMs, loc),
			Parts:      parts,
		})
	}
	return renderTemplate("search.tpl", searchView{
		Query:         strVal(result["query"]),
		Shown:         shown,
		Offset:        offset,
		Sort:          strVal(result["sort"]),
		HasMore:       boolVal(result["has_more"]),
		HasNextOffset: hasNextOffset,
		NextOffset:    nextOffset,
		Messages:      msgs,
	})
}

// FormatSend validates and extracts the text from 0.3's message send response.
func FormatSend(result map[string]any) (string, *CommandError) {
	if len(result) != 1 {
		return "", &CommandError{Code: "SEND_RESPONSE_INVALID", Message: "Message send returned an invalid response."}
	}
	text, ok := result["text"].(string)
	if !ok || text == "" {
		return "", &CommandError{Code: "SEND_RESPONSE_INVALID", Message: "Message send returned an invalid response."}
	}
	return text, nil
}

// FormatSendResult renders 0.3's send_result.tpl.
func FormatSendResult(deliveryState, target, messageID string) string {
	return renderTemplate("send_result.tpl", sendResultView{
		DeliveryState: deliveryState,
		Target:        target,
		MessageID:     messageID,
	})
}

// FormatUnfollow renders 0.3's unfollow.tpl.
func FormatUnfollow(result map[string]any) string {
	return renderTemplate("unfollow.tpl", unfollowView{
		Changed: boolVal(result["changed"]),
		Target:  strVal(result["target"]),
	})
}

// FormatFreshnessHold renders 0.3's freshness_hold.tpl (using node-local time).
func FormatFreshnessHold(hold map[string]any, loc *time.Location) string {
	msgs := listVal(hold["messages"])
	refs := listVal(hold["referenced_messages"])
	total, _ := int64Val(hold["newer_message_total"])
	quotedTarget, _ := json.Marshal(strVal(hold["target"]))
	var first, last int64
	if len(msgs) > 0 {
		first, _ = int64Val(mapVal(msgs[0])["seq"])
		last, _ = int64Val(mapVal(msgs[len(msgs)-1])["seq"])
	}
	refLines := make([]string, 0, len(refs))
	for i, raw := range refs {
		refLines = append(refLines, FormatReadMessage(mapVal(raw), i+1, len(refs), loc))
	}
	msgLines := make([]string, 0, len(msgs))
	for i, raw := range msgs {
		msgLines = append(msgLines, FormatReadMessage(mapVal(raw), i+1, len(msgs), loc))
	}
	return renderTemplate("freshness_hold.tpl", freshnessHoldView{
		Total:           total,
		Shown:           int64(len(msgs)),
		FirstSeq:        first,
		LastSeq:         last,
		ReferencedLines: refLines,
		MessageLines:    msgLines,
		Target:          string(quotedTarget),
	})
}

// FormatUTCTimestamp formats epoch milliseconds as YYYY-MM-DDTHH:MM:SS.mmmZ matching 0.3.
func FormatUTCTimestamp(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}

func quotedReminderTitle(reminder map[string]any) string {
	raw, _ := json.Marshal(strVal(reminder["title"]))
	return string(raw)
}

// FormatReminderSchedule renders 0.3's reminder_schedule.tpl.
func FormatReminderSchedule(result map[string]any) string {
	reminder := mapVal(result["reminder"])
	nextFire, _ := int64Val(reminder["next_fire_at_ms"])
	return renderTemplate("reminder_schedule.tpl", reminderScheduleView{
		ReminderID: strVal(reminder["reminder_id"]),
		RepeatRule: strVal(reminder["repeat_rule"]),
		Title:      quotedReminderTitle(reminder),
		NextFire:   FormatUTCTimestamp(nextFire),
	})
}

// FormatReminderList renders 0.3's reminder_list.tpl.
func FormatReminderList(result map[string]any) string {
	rawItems := listVal(result["reminders"])
	items := make([]reminderListItemView, 0, len(rawItems))
	for _, raw := range rawItems {
		r := mapVal(raw)
		state := strVal(r["state"])
		var tsKey string
		switch state {
		case "scheduled":
			tsKey = "next_fire_at_ms"
		case "fired":
			tsKey = "last_fired_at_ms"
		case "canceled":
			tsKey = "canceled_at_ms"
		default:
			continue
		}
		ts, _ := int64Val(r[tsKey])
		items = append(items, reminderListItemView{
			ReminderID: strVal(r["reminder_id"]),
			State:      state,
			RepeatRule: strVal(r["repeat_rule"]),
			Timestamp:  FormatUTCTimestamp(ts),
			Title:      quotedReminderTitle(r),
			Anchor:     strVal(r["anchor_message_id"]),
		})
	}
	return renderTemplate("reminder_list.tpl", reminderListView{Reminders: items})
}

func formatReminderMutation(result map[string]any, verb string, includeNext bool) string {
	reminder := mapVal(result["reminder"])
	nextFire := ""
	if includeNext {
		ts, _ := int64Val(reminder["next_fire_at_ms"])
		nextFire = FormatUTCTimestamp(ts)
	}
	return renderTemplate("reminder_mutation.tpl", reminderMutationView{
		Verb:       verb,
		ReminderID: strVal(reminder["reminder_id"]),
		NextFire:   nextFire,
	})
}

// FormatReminderSnooze renders 0.3's reminder_mutation.tpl for snooze.
func FormatReminderSnooze(result map[string]any) string {
	return formatReminderMutation(result, "snoozed", true)
}

// FormatReminderUpdate renders 0.3's reminder_mutation.tpl for update.
func FormatReminderUpdate(result map[string]any) string {
	return formatReminderMutation(result, "updated", true)
}

// FormatReminderCancel renders 0.3's reminder_mutation.tpl for cancel.
func FormatReminderCancel(result map[string]any) string {
	return formatReminderMutation(result, "canceled", false)
}

type nodeVersionView struct {
	Distribution string
	Version      string
}

type nodeUpgradeView struct {
	Distribution     string
	InstalledVersion string
	UpgradeVersion   string
	ReminderID       string
}

// FormatNodeVersion renders 0.3's bcc/node/version.tpl.
func FormatNodeVersion(distribution, version string) string {
	return renderTemplate("node_version.tpl", nodeVersionView{
		Distribution: distribution,
		Version:      version,
	})
}

// FormatNodeUpgrade renders 0.3's bcc/node/upgrade.tpl.
func FormatNodeUpgrade(distribution, installedVersion, upgradeVersion, reminderID string) string {
	return renderTemplate("node_upgrade.tpl", nodeUpgradeView{
		Distribution:     distribution,
		InstalledVersion: installedVersion,
		UpgradeVersion:   upgradeVersion,
		ReminderID:       reminderID,
	})
}

func mapVal(v any) map[string]any {
	switch m := v.(type) {
	case map[string]any:
		return m
	case map[any]any:
		out := make(map[string]any, len(m))
		for k, val := range m {
			out[fmt.Sprint(k)] = val
		}
		return out
	}
	return nil
}

func listVal(v any) []any {
	switch s := v.(type) {
	case []any:
		return s
	case map[any]any:
		out := make([]any, 0, len(s))
		for i := int64(1); ; i++ {
			item, ok := s[i]
			if !ok {
				return out
			}
			out = append(out, item)
		}
	}
	return nil
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}

func boolVal(v any) bool {
	b, _ := v.(bool)
	return b
}

func int64Val(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	}
	return 0, false
}
