package conversation

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// SearchMessages executes SQL-level message history search with strict 0.3 parity:
//   - Max 5 whitespace-separated query fragments (all must match case-insensitively).
//   - Limit in [1, 50] (default 20), offset >= 0.
//   - Validates sender (`""` or `"@"` -> INVALID_SENDER), time range (after > before -> INVALID_TIME_RANGE),
//     and requires at least one filter in agent-scoped (`dangerous_individual`) mode (SEARCH_FILTER_REQUIRED).
//   - Supports sort="time" (default) and sort="relevance" (BM25 scoring over matched messages).
//   - Builds 240-char preview snippets centered on earliest match with highlighted SnippetParts.
func (s *Store) SearchMessages(ctx context.Context, req SearchRequest) (*SearchResult, error) {
	if req.Limit == 0 {
		req.Limit = 20
	}
	if req.Limit < 1 || req.Limit > 50 {
		return nil, &CommandError{Code: "INVALID_LIMIT", Message: "search limit must be between 1 and 50"}
	}
	if req.Offset < 0 {
		return nil, &CommandError{Code: "INVALID_OFFSET", Message: "offset must be a non-negative integer"}
	}
	sortMode := strings.ToLower(strings.TrimSpace(req.Sort))
	if sortMode == "" {
		sortMode = "time"
	}
	if sortMode != "time" && sortMode != "relevance" {
		return nil, &CommandError{Code: "INVALID_SORT", Message: "sort must be time or relevance"}
	}

	fragments := strings.Fields(strings.TrimSpace(req.Query))
	if len(fragments) > 5 {
		fragments = fragments[:5]
	}
	normQuery := strings.Join(fragments, " ")

	sender := strings.TrimSpace(req.Sender)
	if req.Sender != "" && (sender == "" || sender == "@") {
		return nil, &CommandError{Code: "INVALID_SENDER", Message: "sender must be a handle, id, or self"}
	}
	if req.AfterMs != nil && req.BeforeMs != nil && *req.AfterMs > *req.BeforeMs {
		return nil, &CommandError{Code: "INVALID_TIME_RANGE", Message: "after must be at or before before"}
	}
	if req.ScopeConversationID == "" &&
		normQuery == "" &&
		strings.TrimSpace(req.RawTarget) == "" &&
		sender == "" &&
		req.AfterMs == nil &&
		req.BeforeMs == nil {
		return nil, &CommandError{
			Code:    "SEARCH_FILTER_REQUIRED",
			Message: "Search requires a query, target, sender, or time filter",
		}
	}

	reviewFilter := req.ReviewStatus
	if reviewFilter == "" {
		reviewFilter = ReviewApproved
	}
	if reviewFilter != "*" {
		var err error
		reviewFilter, err = NormalizeReviewStatus(reviewFilter)
		if err != nil {
			return nil, err
		}
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}

	where := []string{
		`m.agent_id = ?`,
		`(m.is_outbound = 0 OR m.delivery_state IN ('', 'sent', 'queued'))`,
	}
	args := []any{req.AgentID}

	if req.ScopeConversationID != "" {
		where = append(where, `m.conversation_id = ?`)
		args = append(args, req.ScopeConversationID)
	}
	if strings.TrimSpace(req.RawTarget) != "" {
		conv, err := s.ResolveTarget(ctx, req.AgentID, req.RawTarget)
		if err != nil {
			return nil, err
		}
		if err := requireInReach(req.ScopeConversationID, conv.ID, req.RawTarget); err != nil {
			return nil, err
		}
		if reviewFilter != "*" && conv.ReviewStatus != reviewFilter {
			return nil, &CommandError{
				Code:    "TARGET_NOT_FOUND",
				Message: fmt.Sprintf("inbox target is not %s: %s", reviewFilter, req.RawTarget),
			}
		}
		if req.ScopeConversationID == "" {
			where = append(where, `m.conversation_id = ?`)
			args = append(args, conv.ID)
		}
	}
	if reviewFilter != "*" {
		where = append(where, `c.review_status = ?`)
		args = append(args, reviewFilter)
	}
	if sender == "self" {
		where = append(where, `m.is_outbound = 1`)
	} else if sender != "" {
		tok := strings.TrimPrefix(sender, "@")
		where = append(where, `m.is_outbound = 0 AND (`+db.LowerExpr("m.sender_handle")+` = ? OR m.sender_id = ?)`)
		args = append(args, strings.ToLower(tok), tok)
	}
	if req.AfterMs != nil {
		where = append(where, `m.created_at >= ?`)
		args = append(args, *req.AfterMs)
	}
	if req.BeforeMs != nil {
		where = append(where, `m.created_at <= ?`)
		args = append(args, *req.BeforeMs)
	}
	// Preserve authorized corpus scope (target/sender/time/review filters WITHOUT query fragments)
	// so BM25 IDF and average document length reflect the full scoped corpus, matching 0.3.
	corpusWhere := slices.Clone(where)
	corpusArgs := slices.Clone(args)

	if len(fragments) > 0 {
		handled := false
		if ts, ok := db.Dialect.(storage.TextSearchDialect); ok {
			if clause, tsArgs, okTS := ts.TextSearchPredicate("m", "body", fragments); okTS && strings.TrimSpace(clause) != "" {
				where = append(where, "("+clause+")")
				args = append(args, tsArgs...)
				handled = true
			}
		}
		if !handled {
			lowerBody := db.LowerExpr("m.body")
			for _, frag := range fragments {
				where = append(where, lowerBody+` LIKE ? ESCAPE '!'`)
				args = append(args, "%"+escapeLike(strings.ToLower(frag))+"%")
			}
		}
	}

	// Terms eligible for BM25 relevance ranking (matches 0.3: len >= 3; otherwise fall back to time).
	var terms []string
	seenTerm := make(map[string]struct{})
	for _, frag := range fragments {
		if len([]rune(frag)) >= 3 {
			low := strings.ToLower(frag)
			if _, dup := seenTerm[low]; !dup {
				seenTerm[low] = struct{}{}
				terms = append(terms, low)
			}
		}
	}
	effectiveSort := sortMode
	if len(terms) == 0 {
		effectiveSort = "time"
	}

	baseSelect := `SELECT m.id, m.conversation_id, m.agent_id, m.seq, m.target, m.provider_msg_id, m.provider_msg_ids_json,
	                      m.sender_id, m.sender_handle, m.sender_name, m.sender_type, m.body, m.reply_to_id, m.edit_of_id, m.edit_version,
	                      m.mentions_agent, m.notifies_runtime, m.is_outbound, m.delivery_state, m.error_message, m.metadata_json, m.created_at,
	                      c.channel_id, c.kind, c.display_name, c.target_handle, c.target_handle_key
	               FROM messages m
	               JOIN conversations c ON c.id = m.conversation_id
	               WHERE ` + strings.Join(where, " AND ")

	var (
		cands   []searchCandidate
		hasMore bool
	)

	if effectiveSort == "time" {
		qArgs := append(slices.Clone(args), req.Limit+1, req.Offset)
		rows, err := querySQL(ctx, db, db.SQL,
			baseSelect+` ORDER BY m.created_at DESC, m.seq DESC LIMIT ? OFFSET ?`,
			qArgs...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			cand, scanErr := scanSearchCandidate(rows)
			if scanErr != nil {
				rows.Close()
				return nil, scanErr
			}
			cands = append(cands, cand)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
		if len(cands) > req.Limit {
			hasMore = true
			cands = cands[:req.Limit]
		}
	} else {
		// Relevance sort: compute BM25 corpus statistics (N, avgLen, df) across the full scoped
		// corpus BEFORE query-fragment filtering so rare terms outweigh common terms (0.3 parity),
		// then load and score matched candidates.
		corpusStats, err := computeCorpusBM25Stats(ctx, db, corpusWhere, corpusArgs, terms)
		if err != nil {
			return nil, err
		}

		rows, err := querySQL(ctx, db, db.SQL,
			baseSelect+` ORDER BY m.created_at DESC, m.seq DESC`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			cand, scanErr := scanSearchCandidate(rows)
			if scanErr != nil {
				rows.Close()
				return nil, scanErr
			}
			cands = append(cands, cand)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()

		scoreBM25(cands, terms, corpusStats)
		slices.SortFunc(cands, func(a, b searchCandidate) int {
			if c := cmp.Compare(b.score, a.score); c != 0 {
				return c
			}
			if c := cmp.Compare(b.msg.CreatedAt, a.msg.CreatedAt); c != 0 {
				return c
			}
			return cmp.Compare(b.msg.Seq, a.msg.Seq)
		})
		if req.Offset >= len(cands) {
			cands = nil
		} else {
			cands = cands[req.Offset:]
			if len(cands) > req.Limit {
				hasMore = true
				cands = cands[:req.Limit]
			}
		}
	}

	targetCache := make(map[string]string, len(cands))
	hits := make([]SearchHit, 0, len(cands))
	for _, cand := range cands {
		displayTarget, ok := targetCache[cand.msg.ConversationID]
		if !ok {
			conv := Conversation{
				ID:              cand.msg.ConversationID,
				AgentID:         cand.msg.AgentID,
				Kind:            cand.kind,
				DisplayName:     cand.displayName,
				TargetHandle:    cand.targetHandle,
				TargetHandleKey: cand.targetHandleKey,
				Target:          cand.msg.Target,
			}
			var derr error
			displayTarget, derr = s.displayTargetQ(ctx, db, db.SQL, conv)
			if derr != nil {
				displayTarget = cand.msg.Target
			}
			targetCache[cand.msg.ConversationID] = displayTarget
		}
		snippet, parts := buildSnippet(cand.msg.Body, fragments)
		canonical := Conversation{ID: cand.msg.ConversationID, Kind: cand.kind}.CanonicalTarget()
		hits = append(hits, SearchHit{
			MessageID:       cand.msg.ID,
			ConversationID:  cand.msg.ConversationID,
			Target:          displayTarget,
			CanonicalTarget: canonical,
			ChannelID:       cand.channelID,
			Kind:            cand.kind,
			IsOutbound:      cand.msg.IsOutbound,
			SenderID:        cand.msg.SenderID,
			SenderHandle:    cand.msg.SenderHandle,
			SenderName:      cand.msg.SenderName,
			SenderType:      cand.msg.SenderType,
			AtMs:            cand.msg.CreatedAt,
			Body:            cand.msg.Body,
			Snippet:         snippet,
			Parts:           parts,
		})
	}

	res := &SearchResult{
		Query:   normQuery,
		Sort:    effectiveSort,
		Hits:    hits,
		Offset:  req.Offset,
		HasMore: hasMore,
	}
	if hasMore {
		next := req.Offset + len(hits)
		res.NextOffset = &next
	}
	return res, nil
}

type searchCandidate struct {
	msg             Message
	channelID       string
	kind            string
	displayName     string
	targetHandle    string
	targetHandleKey string
	score           float64
}

func scanSearchCandidate(scanner interface{ Scan(...any) error }) (searchCandidate, error) {
	var out searchCandidate
	var providerIDsJSON, metadataJSON string
	var mentions, notifies, outbound int
	err := scanner.Scan(
		&out.msg.ID, &out.msg.ConversationID, &out.msg.AgentID, &out.msg.Seq, &out.msg.Target,
		&out.msg.ProviderMsgID, &providerIDsJSON,
		&out.msg.SenderID, &out.msg.SenderHandle, &out.msg.SenderName, &out.msg.SenderType,
		&out.msg.Body, &out.msg.ReplyToID, &out.msg.EditOfID, &out.msg.EditVersion,
		&mentions, &notifies, &outbound, &out.msg.DeliveryState, &out.msg.ErrorMessage, &metadataJSON, &out.msg.CreatedAt,
		&out.channelID, &out.kind, &out.displayName, &out.targetHandle, &out.targetHandleKey,
	)
	if err != nil {
		return out, err
	}
	out.msg.MentionsAgent = mentions != 0
	out.msg.NotifiesRuntime = notifies != 0
	out.msg.IsOutbound = outbound != 0
	return out, nil
}

type bm25CorpusStats struct {
	docCount int
	avgLen   float64
	docFreq  []int
}

func computeCorpusBM25Stats(
	ctx context.Context,
	db *storage.DB,
	corpusWhere []string,
	corpusArgs []any,
	terms []string,
) (bm25CorpusStats, error) {
	stats := bm25CorpusStats{
		docFreq: make([]int, len(terms)),
	}
	if len(terms) == 0 {
		return stats, nil
	}
	rows, err := querySQL(ctx, db, db.SQL,
		`SELECT m.body FROM messages m JOIN conversations c ON c.id = m.conversation_id WHERE `+strings.Join(corpusWhere, " AND "),
		corpusArgs...,
	)
	if err != nil {
		return stats, err
	}
	defer rows.Close()

	var totalLen float64
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return stats, err
		}
		stats.docCount++
		low := strings.ToLower(body)
		totalLen += float64(len([]rune(low)))
		for ti, term := range terms {
			if strings.Contains(low, term) {
				stats.docFreq[ti]++
			}
		}
	}
	if err := rows.Err(); err != nil {
		return stats, err
	}
	if stats.docCount > 0 {
		stats.avgLen = totalLen / float64(stats.docCount)
	}
	if stats.avgLen <= 0 {
		stats.avgLen = 1
	}
	return stats, nil
}

func scoreBM25(cands []searchCandidate, terms []string, stats bm25CorpusStats) {
	if len(cands) == 0 || len(terms) == 0 {
		return
	}
	n := stats.docCount
	avgLen := stats.avgLen
	docFreq := stats.docFreq
	if n <= 0 || len(docFreq) != len(terms) {
		n = len(cands)
		docFreq = make([]int, len(terms))
		var totalLen float64
		for i := range cands {
			b := strings.ToLower(cands[i].msg.Body)
			totalLen += float64(len([]rune(b)))
			for ti, term := range terms {
				if strings.Contains(b, term) {
					docFreq[ti]++
				}
			}
		}
		avgLen = totalLen / float64(n)
		if avgLen <= 0 {
			avgLen = 1
		}
	}
	for i := range cands {
		b := strings.ToLower(cands[i].msg.Body)
		docLen := float64(len([]rune(b)))
		var sum float64
		for ti, term := range terms {
			tf := float64(strings.Count(b, term))
			if tf == 0 {
				continue
			}
			df := float64(docFreq[ti])
			idf := math.Log(1.0 + (float64(n)-df+0.5)/(df+0.5))
			sum += (idf * tf * 2.2) / (tf + 1.2*(0.25+0.75*(docLen/avgLen)))
		}
		cands[i].score = sum
	}
}

func buildSnippet(rawBody string, fragments []string) (string, []SnippetPart) {
	collapsed := strings.Join(strings.Fields(rawBody), " ")
	runes := []rune(collapsed)
	if len(runes) == 0 {
		return "", nil
	}
	// Find earliest rune index of any fragment (case-insensitive via regexp on original text).
	firstPos := -1
	res := make([]*regexp.Regexp, 0, len(fragments))
	for _, frag := range fragments {
		if frag == "" {
			continue
		}
		re, err := regexp.Compile("(?i)" + regexp.QuoteMeta(frag))
		if err != nil {
			continue
		}
		res = append(res, re)
		if loc := re.FindStringIndex(collapsed); loc != nil {
			rPos := len([]rune(collapsed[:loc[0]]))
			if firstPos < 0 || rPos < firstPos {
				firstPos = rPos
			}
		}
	}
	if firstPos < 0 {
		firstPos = 0
	}

	start := max(0, firstPos-80)
	maxLen := 240
	if start > 0 {
		maxLen--
	}
	end := min(len(runes), start+maxLen)
	if end < len(runes) {
		end--
	}
	window := string(runes[start:end])
	prefix := ""
	if start > 0 {
		prefix = "…"
	}
	suffix := ""
	if end < len(runes) {
		suffix = "…"
	}
	snippet := prefix + window + suffix

	if len(res) == 0 {
		return snippet, []SnippetPart{{Text: snippet, Matched: false}}
	}

	// Highlight non-overlapping case-insensitive fragment occurrences directly on snippet bytes.
	type span struct{ start, end int }
	var spans []span
	for _, re := range res {
		for _, loc := range re.FindAllStringIndex(snippet, -1) {
			if loc[1] > loc[0] {
				spans = append(spans, span{start: loc[0], end: loc[1]})
			}
		}
	}
	if len(spans) == 0 {
		return snippet, []SnippetPart{{Text: snippet, Matched: false}}
	}
	slices.SortFunc(spans, func(a, b span) int {
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		return cmp.Compare(b.end, a.end)
	})
	var merged []span
	for _, sp := range spans {
		if len(merged) == 0 || sp.start > merged[len(merged)-1].end {
			merged = append(merged, sp)
		} else if sp.end > merged[len(merged)-1].end {
			merged[len(merged)-1].end = sp.end
		}
	}
	var parts []SnippetPart
	pos := 0
	for _, sp := range merged {
		if sp.start > pos {
			parts = append(parts, SnippetPart{Text: snippet[pos:sp.start], Matched: false})
		}
		parts = append(parts, SnippetPart{Text: snippet[sp.start:sp.end], Matched: true})
		pos = sp.end
	}
	if pos < len(snippet) {
		parts = append(parts, SnippetPart{Text: snippet[pos:], Matched: false})
	}
	return snippet, parts
}
