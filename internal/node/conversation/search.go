package conversation

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

var reSearchHighlightToken = regexp.MustCompile(`"[^"]+"|\S+`)

// SearchMessages executes SQL-level message history search with strict 0.3 parity:
//   - Max 5 whitespace-separated query fragments (all must match case-insensitively).
//   - Limit in [1, 50] (default 20 when not explicitly set), offset >= 0.
//   - Case-sensitive sort ("time" or "relevance"), explicit empty/whitespace sender rejection.
//   - Executes target lookup, BM25 corpus stats, candidate query, and target display resolution
//     inside a single snapshot read transaction (F43).
func (s *Store) SearchMessages(ctx context.Context, req SearchRequest) (*SearchResult, error) {
	if !req.LimitSet && req.Limit == 0 {
		req.Limit = 20
	}
	if req.Limit < 1 || req.Limit > 50 {
		return nil, &CommandError{Code: "INVALID_LIMIT", Message: "search limit must be between 1 and 50"}
	}
	if req.Offset < 0 {
		return nil, &CommandError{Code: "INVALID_OFFSET", Message: "offset must be a non-negative integer"}
	}
	sortMode := req.Sort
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
	if (req.SenderSet || req.Sender != "") && (sender == "" || sender == "@") {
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

	// Terms eligible for BM25 relevance ranking: deduplicate case-sensitively on original
	// fragments with len >= 3 (matching 0.3 repository/__init__.py:1585-1587, F34).
	var terms []string
	seenTerm := make(map[string]struct{})
	for _, frag := range fragments {
		if len([]rune(frag)) >= 3 {
			if _, dup := seenTerm[frag]; !dup {
				seenTerm[frag] = struct{}{}
				terms = append(terms, strings.ToLower(frag))
			}
		}
	}
	effectiveSort := sortMode
	if len(terms) == 0 {
		effectiveSort = "time"
	}

	var result *SearchResult
	readOpts := storage.ReadOptions{
		Snapshot:    true,
		QueryBudget: req.QueryBudget,
	}
	err = db.Read(ctx, readOpts, func(rctx context.Context, q storage.Querier) error {
		const searchTimeExpr = `COALESCE(m.provider_time_ms, m.received_at_ms, m.created_at)`

		where := []string{
			`m.agent_id = ?`,
			`(m.is_outbound = 0 OR m.delivery_state IN ('sent', 'queued'))`,
		}
		args := []any{req.AgentID}

		if req.ScopeConversationID != "" {
			where = append(where, `m.conversation_id = ?`)
			args = append(args, req.ScopeConversationID)
		}
		if strings.TrimSpace(req.RawTarget) != "" {
			conv, err := s.resolveTargetQ(rctx, db, q, req.AgentID, req.RawTarget)
			if err != nil {
				return err
			}
			if err := requireInReach(req.ScopeConversationID, conv.ID, req.RawTarget); err != nil {
				return err
			}
			if reviewFilter != "*" && conv.ReviewStatus != reviewFilter {
				return &CommandError{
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
			// Match 0.3 repository/__init__.py:1608-1640 (F34): only fall back to sender_id when sender_handle is empty.
			where = append(where, `m.is_outbound = 0 AND (`+db.LowerExpr("m.sender_handle")+` = ? OR (m.sender_handle = '' AND m.sender_id = ?))`)
			args = append(args, strings.ToLower(tok), tok)
		}
		if req.AfterMs != nil {
			where = append(where, searchTimeExpr+` >= ?`)
			args = append(args, *req.AfterMs)
		}
		if req.BeforeMs != nil {
			where = append(where, searchTimeExpr+` <= ?`)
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

		baseSelect := `SELECT ` + qualifiedMessageSelectCols + `,
		                      ` + searchTimeExpr + ` AS search_at_ms,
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
			rows, err := querySQL(rctx, db, q,
				baseSelect+` ORDER BY `+searchTimeExpr+` DESC, m.seq DESC LIMIT ? OFFSET ?`,
				qArgs...,
			)
			if err != nil {
				return err
			}
			for rows.Next() {
				cand, scanErr := scanSearchCandidate(rows)
				if scanErr != nil {
					rows.Close()
					return scanErr
				}
				cands = append(cands, cand)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
			if len(cands) > req.Limit {
				hasMore = true
				cands = cands[:req.Limit]
			}
		} else {
			// Relevance sort: compute BM25 corpus statistics (N, avgLen, df) across the full scoped
			// corpus BEFORE query-fragment filtering so rare terms outweigh common terms (0.3 parity),
			// then load and score matched candidates inside the same snapshot.
			corpusStats, err := computeCorpusBM25Stats(rctx, db, q, corpusWhere, corpusArgs, terms)
			if err != nil {
				return err
			}

			rows, err := querySQL(rctx, db, q,
				baseSelect+` ORDER BY `+searchTimeExpr+` DESC, m.seq DESC`,
				args...,
			)
			if err != nil {
				return err
			}
			for rows.Next() {
				cand, scanErr := scanSearchCandidate(rows)
				if scanErr != nil {
					rows.Close()
					return scanErr
				}
				cands = append(cands, cand)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()

			scoreBM25(cands, terms, corpusStats)
			slices.SortFunc(cands, func(a, b searchCandidate) int {
				if c := cmp.Compare(b.score, a.score); c != 0 {
					return c
				}
				if c := cmp.Compare(b.searchAtMs, a.searchAtMs); c != 0 {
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
				displayTarget, derr = s.displayTargetQ(rctx, db, q, conv)
				if derr != nil {
					// Match 0.3 repository/__init__.py:1849-1857 (F35): propagate target resolution errors.
					return derr
				}
				targetCache[cand.msg.ConversationID] = displayTarget
			}
			snippet, parts := buildSnippet(cand.msg.Body, normQuery, fragments)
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
				AtMs:            cand.searchAtMs,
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
		result = res
		return nil
	})
	if err != nil {
		if errors.Is(err, storage.ErrStorageQueryTimeout) {
			return nil, &CommandError{Code: "SEARCH_TIMEOUT", Message: "message search timed out"}
		}
		return nil, err
	}
	return result, nil
}

type searchCandidate struct {
	msg             Message
	searchAtMs      int64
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
	var providerTimeMs, receivedAtMs, providerAttemptedAtMs, completedAtMs *int64
	err := scanner.Scan(
		&out.msg.ID, &out.msg.ConversationID, &out.msg.AgentID, &out.msg.Seq, &out.msg.Target,
		&out.msg.ProviderMsgID, &providerIDsJSON,
		&out.msg.SenderID, &out.msg.SenderHandle, &out.msg.SenderName, &out.msg.SenderType,
		&out.msg.Body, &out.msg.ReplyToID, &out.msg.EditOfID, &out.msg.EditVersion,
		&mentions, &notifies, &outbound, &out.msg.DeliveryState, &out.msg.ErrorMessage, &metadataJSON,
		&providerTimeMs, &receivedAtMs, &providerAttemptedAtMs, &completedAtMs, &out.msg.ProviderReceiptRef, &out.msg.ErrorKind,
		&out.msg.CreatedAt,
		&out.searchAtMs,
		&out.channelID, &out.kind, &out.displayName, &out.targetHandle, &out.targetHandleKey,
	)
	if err != nil {
		return out, err
	}
	var bErr error
	if out.msg.MentionsAgent, bErr = decodeRequiredBool("messages.mentions_agent", mentions); bErr != nil {
		return out, bErr
	}
	if out.msg.NotifiesRuntime, bErr = decodeRequiredBool("messages.notifies_runtime", notifies); bErr != nil {
		return out, bErr
	}
	if out.msg.IsOutbound, bErr = decodeRequiredBool("messages.is_outbound", outbound); bErr != nil {
		return out, bErr
	}
	out.msg.ProviderTimeMs = providerTimeMs
	out.msg.ReceivedAtMs = receivedAtMs
	out.msg.ProviderAttemptedAtMs = providerAttemptedAtMs
	out.msg.CompletedAtMs = completedAtMs
	if out.msg.ProviderMsgIDs, err = decodeProviderIDsJSON(providerIDsJSON); err != nil {
		return out, err
	}
	if out.msg.Metadata, err = decodeMetadataJSON(metadataJSON); err != nil {
		return out, err
	}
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
	q readQuerier,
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
	rows, err := querySQL(ctx, db, q,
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

func buildSnippet(rawBody string, normQuery string, fragments []string) (string, []SnippetPart) {
	collapsed := strings.Join(strings.Fields(rawBody), " ")
	runes := []rune(collapsed)
	if len(runes) == 0 {
		return "", nil
	}
	// Find earliest rune index of any query fragment (0.3 repository/__init__.py:1857).
	firstPos := -1
	for _, frag := range fragments {
		if frag == "" {
			continue
		}
		re, err := regexp.Compile("(?i)" + regexp.QuoteMeta(frag))
		if err != nil {
			continue
		}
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

	// Match 0.3 serialize.py:114-137 (F41): group quoted segments, strip quotes/spaces,
	// sort longest-first, and match with a single non-overlapping case-insensitive alternation regex.
	highlightSet := make(map[string]struct{})
	var highlightFrags []string
	for _, rawTok := range reSearchHighlightToken.FindAllString(normQuery, -1) {
		cleaned := strings.TrimSpace(strings.Trim(rawTok, `"`))
		if cleaned == "" {
			continue
		}
		if _, dup := highlightSet[cleaned]; !dup {
			highlightSet[cleaned] = struct{}{}
			highlightFrags = append(highlightFrags, cleaned)
		}
	}
	if len(highlightFrags) == 0 {
		return snippet, []SnippetPart{{Text: snippet, Matched: false}}
	}
	slices.SortFunc(highlightFrags, func(a, b string) int {
		if c := cmp.Compare(len([]rune(b)), len([]rune(a))); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	quoted := make([]string, len(highlightFrags))
	for i, frag := range highlightFrags {
		quoted[i] = regexp.QuoteMeta(frag)
	}
	pattern, err := regexp.Compile("(?i)(" + strings.Join(quoted, "|") + ")")
	if err != nil {
		return snippet, []SnippetPart{{Text: snippet, Matched: false}}
	}
	matches := pattern.FindAllStringIndex(snippet, -1)
	if len(matches) == 0 {
		return snippet, []SnippetPart{{Text: snippet, Matched: false}}
	}
	var parts []SnippetPart
	pos := 0
	for _, loc := range matches {
		if loc[0] > pos {
			parts = append(parts, SnippetPart{Text: snippet[pos:loc[0]], Matched: false})
		}
		if loc[1] > loc[0] {
			parts = append(parts, SnippetPart{Text: snippet[loc[0]:loc[1]], Matched: true})
		}
		pos = loc[1]
	}
	if pos < len(snippet) {
		parts = append(parts, SnippetPart{Text: snippet[pos:], Matched: false})
	}
	return snippet, parts
}
