package messages

import (
	"database/sql"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// SearchRequest holds parameters for SearchMessages.
type SearchRequest struct {
	Query     string
	RawTarget *string
	Sender    *string
	AfterMs   *int64
	BeforeMs  *int64
	Sort      string
	Limit     int64
	Offset    int64
}

// SearchHit is one matched message.
type SearchHit struct {
	MessageID       string
	ThreadID        string
	Target          string
	CanonicalTarget string
	Channel         string
	TargetKind      string
	Direction       string
	Sender          *Sender
	SenderKind      string
	AtMs            int64
	Body            string
	Snippet         string
}

// SearchResult is one page of hits.
type SearchResult struct {
	Query      string
	Sort       string
	Hits       []SearchHit
	Offset     int64
	HasMore    bool
	NextOffset *int64
}

const searchTime = "COALESCE(message.provider_time_ms, message.received_at_ms, message.created_at_ms)"

// SearchMessages searches stored messages: terms of three or more characters use the
// full-text index while shorter terms use a substring test; relevance uses a BM25
// approximation (k1 1.2, b 0.75).
func (s *Store) SearchMessages(r SearchRequest, thread *actor.Thread, review string) (SearchResult, error) {
	if r.Limit < 0 {
		return SearchResult{}, codedf("INVALID_COMMAND", "search limit must be non-negative")
	}
	if r.Limit == math.MaxInt64 {
		return SearchResult{}, codedf("INVALID_COMMAND", "search limit is out of range")
	}
	if r.Offset < 0 {
		return SearchResult{}, codedf("INVALID_COMMAND", "search offset must be non-negative")
	}
	query := strings.TrimSpace(r.Query)
	fragments := strings.Fields(query)
	var terms []string
	for _, f := range fragments {
		if runeLen(f) >= 3 && !slices.Contains(terms, f) {
			terms = append(terms, f)
		}
	}
	sort := r.Sort
	if len(terms) == 0 {
		sort = "time"
	}
	where, args := filter{thread: thread, deliveryStates: historyStates}.where(s.agent, "message")
	conds := []string{where}
	if r.RawTarget != nil {
		target, err := s.ResolveTarget(*r.RawTarget)
		if err != nil {
			return SearchResult{}, err
		}
		if thread != nil && actor.Thread(target.Thread.ID) != *thread {
			return SearchResult{}, codedf("INVALID_COMMAND", "inbox target is not this conversation: %s", *r.RawTarget)
		}
		if review != "" && target.Session.Review != review {
			return SearchResult{}, codedf("INVALID_COMMAND", "inbox target is not %s: %s", review, *r.RawTarget)
		}
		if thread == nil {
			conds, args = append(conds, "message.thread_id = ?"), append(args, target.Thread.ID)
		}
	}
	if review != "" {
		conds, args = append(conds, "channel.review = ?"), append(args, review)
	}
	switch {
	case r.Sender != nil && *r.Sender == "self":
		conds = append(conds, "message.direction = 'outbound'")
	case r.Sender != nil:
		token := strings.TrimPrefix(*r.Sender, "@")
		conds = append(conds, "message.direction = 'inbound'",
			"(LOWER(message.sender) = LOWER(?) OR (message.sender IS NULL AND message.sender_id = ?))")
		args = append(args, token, token)
	}
	if r.AfterMs != nil {
		conds, args = append(conds, searchTime+" >= ?"), append(args, *r.AfterMs)
	}
	if r.BeforeMs != nil {
		conds, args = append(conds, searchTime+" <= ?"), append(args, *r.BeforeMs)
	}
	from := ` FROM ` + s.t.Messages + ` AS message
		JOIN ` + s.t.Threads + ` AS thread ON thread.agent_id = message.agent_id AND thread.id = message.thread_id
		JOIN ` + s.t.ChannelSessions + ` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id `
	fromArgs := []any{s.agent}

	rank, rankArgs := "0", []any(nil)
	if sort == "relevance" {
		bodyLength := s.d.CharLength("message.body")
		cols := []string{"COUNT(*)", "AVG(" + bodyLength + ")"}
		var colArgs []any
		for _, t := range terms {
			cols, colArgs = append(cols, "SUM(CASE WHEN "+s.d.Contains("message.body")+" THEN 1 ELSE 0 END)"), append(colArgs, t)
		}
		stats := make([]any, len(cols))
		var documents int64
		var average sql.NullFloat64
		frequencies := make([]sql.NullInt64, len(terms))
		stats[0], stats[1] = &documents, &average
		for i := range terms {
			stats[i+2] = &frequencies[i]
		}
		if err := s.row(`SELECT `+strings.Join(cols, ", ")+from+` WHERE `+strings.Join(conds, " AND "),
			append(append(append([]any{}, colArgs...), fromArgs...), args...)...).Scan(stats...); err != nil {
			return SearchResult{}, err
		}
		avg := average.Float64
		if avg == 0 {
			avg = 1
		}
		var parts []string
		for i, t := range terms {
			df := float64(frequencies[i].Int64)
			weight := math.Log(1 + (float64(documents)-df+0.5)/(df+0.5))
			frequency := "((" + s.d.CharLength("LOWER(message.body)") + " - " + s.d.CharLength("REPLACE(LOWER(message.body), LOWER(?), '')") +
				") / (1.0 * " + s.d.CharLength("?") + "))"
			parts = append(parts, "((? * "+frequency+") * 2.2 / ("+frequency+" + 1.2 * (0.25 + (0.75 * "+bodyLength+") / ?)))")
			rankArgs = append(rankArgs, weight, t, t, t, t, avg)
		}
		rank = strings.Join(parts, " + ")
	}
	searchPredicate, searchArg := s.d.Search("message.message_id")
	for _, f := range fragments {
		if runeLen(f) >= 3 {
			conds, args = append(conds, searchPredicate), append(args, searchArg(f))
		} else {
			conds, args = append(conds, s.d.Contains("message.body")), append(args, f)
		}
	}
	order := searchTime + " DESC, message.seq DESC, message.message_id DESC"
	if sort == "relevance" {
		order = rank + " DESC, " + order
	}
	all := append(append(append([]any{}, fromArgs...), args...), rankArgs...)
	msgs, err := s.messagesFromRows(s.query(`SELECT `+prefixed(messageColumns, "message")+from+
		` WHERE `+strings.Join(conds, " AND ")+` ORDER BY `+order+` LIMIT ? OFFSET ?`, append(all, r.Limit+1, r.Offset)...))
	if err != nil {
		return SearchResult{}, err
	}
	hasMore := int64(len(msgs)) > r.Limit
	if hasMore {
		msgs = msgs[:r.Limit]
	}
	display := map[string]string{}
	result := SearchResult{Query: query, Sort: sort, Offset: r.Offset, HasMore: hasMore}
	for _, m := range msgs {
		if _, ok := display[m.Target]; !ok {
			target, err := s.ResolveTarget(m.Target)
			if err != nil {
				return SearchResult{}, err
			}
			display[m.Target] = target.DisplayTarget()
		}
		at := m.ProviderTimeMs
		if at == nil {
			at = m.ReceivedAtMs
		}
		if at == nil {
			at = m.CreatedAtMs
		}
		var atMs int64
		if at != nil {
			atMs = *at
		}
		var channel string
		if m.Channel != nil {
			channel = *m.Channel
		}
		result.Hits = append(result.Hits, SearchHit{
			MessageID: m.MessageID, ThreadID: m.ThreadID, Target: display[m.Target], CanonicalTarget: m.Target,
			Channel: channel, TargetKind: m.TargetKind, Direction: m.Direction, Sender: m.Sender,
			SenderKind: m.SenderKind(), AtMs: atMs, Body: m.Body, Snippet: snippet(m.Body, fragments),
		})
	}
	if hasMore {
		next := r.Offset + int64(len(result.Hits))
		result.NextOffset = &next
	}
	return result, nil
}

// snippet returns up to 240 characters of the whitespace-collapsed body starting 80
// characters before the earliest match, with … marking elided text.
func snippet(body string, fragments []string) string {
	text := []rune(strings.Join(strings.Fields(body), " "))
	lower := []rune(strings.ToLower(string(text)))
	first := -1
	for _, f := range fragments {
		if i := runeIndex(lower, []rune(strings.ToLower(f))); i >= 0 && (first < 0 || i < first) {
			first = i
		}
	}
	start := max(0, first-80)
	if first < 0 {
		start = 0
	}
	end := len(text)
	trim := 0
	if start > 0 {
		trim = 1
	}
	end = min(end, start+240-trim)
	if end < len(text) {
		end--
	}
	out := string(text[start:end])
	if start > 0 {
		out = "…" + out
	}
	if end < len(text) {
		out += "…"
	}
	return out
}

func runeIndex(haystack, needle []rune) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if slices.Equal(haystack[i:i+len(needle)], needle) {
			return i
		}
	}
	return -1
}

func runeLen(s string) int { return len([]rune(s)) }

var queryTokenRE = regexp.MustCompile(`"[^"]+"|\S+`)

// SearchPart is one contiguous span of a search snippet and whether it matched query.
type SearchPart struct {
	Text    string
	Matched bool
}

// HighlightParts splits snippet into alternating unmatched and matched spans for query.
func HighlightParts(snippet, query string) []SearchPart {
	raw := queryTokenRE.FindAllString(query, -1)
	seen := map[string]bool{}
	var fragments []string
	for _, token := range raw {
		f := strings.TrimSpace(strings.Trim(token, `"`))
		if f != "" && !seen[f] {
			seen[f] = true
			fragments = append(fragments, f)
		}
	}
	if len(fragments) == 0 {
		return []SearchPart{{Text: snippet, Matched: false}}
	}
	slices.SortFunc(fragments, func(a, b string) int {
		if diff := runeLen(b) - runeLen(a); diff != 0 {
			return diff
		}
		return strings.Compare(a, b)
	})
	escaped := make([]string, len(fragments))
	for i, f := range fragments {
		escaped[i] = regexp.QuoteMeta(f)
	}
	re := regexp.MustCompile("(?i)(" + strings.Join(escaped, "|") + ")")
	matches := re.FindAllStringIndex(snippet, -1)
	if len(matches) == 0 {
		return []SearchPart{{Text: snippet, Matched: false}}
	}
	parts := make([]SearchPart, 0, len(matches)*2+1)
	pos := 0
	for _, m := range matches {
		parts = append(parts, SearchPart{Text: snippet[pos:m[0]], Matched: false})
		parts = append(parts, SearchPart{Text: snippet[m[0]:m[1]], Matched: true})
		pos = m[1]
	}
	parts = append(parts, SearchPart{Text: snippet[pos:], Matched: false})
	return parts
}

// ResolveTarget resolves raw to exactly one owned conversation.
func (s *Store) ResolveTarget(raw string) (ResolvedTarget, error) {
	targets, err := s.ResolveTargets(raw)
	if err != nil {
		return ResolvedTarget{}, err
	}
	if len(targets) > 1 {
		return ResolvedTarget{}, ErrAmbiguousTarget
	}
	return targets[0], nil
}
