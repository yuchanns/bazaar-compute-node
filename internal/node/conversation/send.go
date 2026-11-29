package conversation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

const deliveryCommitTimeout = 10 * time.Second

// deliveryCommitContext decouples local outbound persistence and draft cleanup from caller/IPC
// deadline cancellation once the external channel provider has already accepted delivery.
func deliveryCommitContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(parent), deliveryCommitTimeout)
}

// ChannelTransport abstracts channel delivery and dm:@handle resolution so conversation
// stays decoupled from the orchestrator runtime.
type ChannelTransport interface {
	Send(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error)
	ResolveDM(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (resolvedTarget string, conversationKey string, err error)
}

// ValidateAttachments enforces 0.3 OutboundAttachmentResolver invariants:
// absolute path, strictly inside workspace, no symlink along any path component,
// no duplicates, regular file only, computing SHA-256 and workspace-relative path.
func ValidateAttachments(workspaceDir string, paths []string) ([]AttachmentSpec, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	wsResolved, err := filepath.EvalSymlinks(workspaceDir)
	if err != nil {
		return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("workspace is not accessible: %v", err)}
	}
	wsAbs, err := filepath.Abs(wsResolved)
	if err != nil {
		return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("resolve workspace path: %v", err)}
	}

	seen := make(map[string]struct{}, len(paths))
	specs := make([]AttachmentSpec, 0, len(paths))
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must not be empty"}
		}
		if !filepath.IsAbs(raw) {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment paths must be absolute"}
		}
		cleaned := filepath.Clean(raw)
		rel, relErr := filepath.Rel(wsAbs, cleaned)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			// Also allow if raw path used an un-evaluated symlink alias of workspaceDir itself (e.g. /var -> /private/var on macOS).
			wsClean, _ := filepath.Abs(workspaceDir)
			rel2, rel2Err := filepath.Rel(wsClean, cleaned)
			if rel2Err != nil || rel2 == "." || rel2 == ".." || strings.HasPrefix(rel2, ".."+string(filepath.Separator)) {
				return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must stay within the workspace"}
			}
			rel = rel2
		}

		// Walk every path segment under wsAbs with Lstat to forbid symlinks inside workspace
		// and verify the final component is a regular file BEFORE calling os.Open (avoids blocking on FIFOs).
		cur := wsAbs
		var lastInfo os.FileInfo
		for _, part := range strings.Split(rel, string(filepath.Separator)) {
			if part == "" || part == "." {
				continue
			}
			cur = filepath.Join(cur, part)
			info, lerr := os.Lstat(cur)
			if lerr != nil {
				return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path cannot contain symbolic links"}
			}
			lastInfo = info
		}
		if lastInfo == nil || !lastInfo.Mode().IsRegular() {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must identify a regular file"}
		}

		resolved, err := filepath.EvalSymlinks(cur)
		if err != nil {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
		}
		finalRel, err := filepath.Rel(wsAbs, resolved)
		if err != nil || finalRel == "." || finalRel == ".." || strings.HasPrefix(finalRel, ".."+string(filepath.Separator)) {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must stay within the workspace"}
		}
		if _, dup := seen[resolved]; dup {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment paths must not contain duplicates"}
		}
		seen[resolved] = struct{}{}

		if resolvedInfo, rerr := os.Lstat(resolved); rerr != nil {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
		} else if !resolvedInfo.Mode().IsRegular() {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must identify a regular file"}
		}

		f, err := os.Open(resolved)
		if err != nil {
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
		}
		st, statErr := f.Stat()
		if statErr != nil {
			f.Close()
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
		}
		if !st.Mode().IsRegular() {
			f.Close()
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: "attachment path must identify a regular file"}
		}
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			f.Close()
			return nil, &CommandError{Code: "INVALID_ATTACHMENTS", Message: fmt.Sprintf("attachment path is not readable: %s", raw)}
		}
		f.Close()

		name := filepath.Base(resolved)
		specs = append(specs, AttachmentSpec{
			AbsPath:      resolved,
			RelativePath: filepath.ToSlash(finalRel),
			Filename:     name,
			ContentType:  mime.TypeByExtension(filepath.Ext(name)),
			SizeBytes:    st.Size(),
			SHA256:       hex.EncodeToString(h.Sum(nil)),
		})
	}
	return specs, nil
}

// revalidateDraftAttachments re-checks every attachment saved in a held draft against the
// current workspace (path confinement, no symlinks, regular file) and verifies its byte size
// and SHA-256 still match the originally validated snapshot so --send-draft never sends
// altered content or records mismatched metadata.
func revalidateDraftAttachments(workspaceDir string, saved []AttachmentSpec) ([]AttachmentSpec, error) {
	if len(saved) == 0 {
		return nil, nil
	}
	paths := make([]string, 0, len(saved))
	for _, spec := range saved {
		p := spec.AbsPath
		if p == "" && workspaceDir != "" && spec.RelativePath != "" {
			p = filepath.Join(workspaceDir, filepath.FromSlash(spec.RelativePath))
		}
		paths = append(paths, p)
	}
	current, err := ValidateAttachments(workspaceDir, paths)
	if err != nil {
		return nil, err
	}
	if len(current) != len(saved) {
		return nil, &CommandError{
			Code:       "INVALID_ATTACHMENTS",
			Message:    "saved draft attachments changed since the draft was saved",
			NextAction: "Send a revised message instead of --send-draft.",
		}
	}
	for i, orig := range saved {
		cur := current[i]
		if cur.SizeBytes != orig.SizeBytes || cur.SHA256 != orig.SHA256 {
			label := orig.RelativePath
			if label == "" {
				label = orig.Filename
			}
			return nil, &CommandError{
				Code:       "INVALID_ATTACHMENTS",
				Message:    fmt.Sprintf("saved draft attachment changed since the draft was saved: %s", label),
				NextAction: "Send a revised message instead of --send-draft.",
			}
		}
	}
	return current, nil
}

// SendMessage delivers a message through transport with full 0.3 semantics:
//   - Two-phase per-conversation locked freshness guard + in-memory drafts (`--send-draft`).
//   - On-demand `dm:@handle` opening towards known human/agent senders, persisting the new
//     approved DM conversation ONLY if outbound delivery actually reached the peer.
//   - Multi-chunk provider ID storage (`provider_msg_ids_json`) and non-retryable `partial`/`unknown` errors.
func (s *Store) SendMessage(ctx context.Context, in SendInput, transport ChannelTransport) (*SendOutcome, error) {
	if transport == nil {
		return nil, errors.New("conversation: nil ChannelTransport")
	}
	if in.SendDraft && (in.Body != "" || len(in.AttachmentPaths) > 0 || strings.TrimSpace(in.ReplyToID) != "") {
		return nil, &CommandError{
			Code:    "INVALID_SEND_DRAFT",
			Message: "--send-draft cannot be combined with body, --reply-to, or --attachment",
		}
	}
	var attSpecs []AttachmentSpec
	if !in.SendDraft && len(in.AttachmentPaths) > 0 {
		var err error
		attSpecs, err = ValidateAttachments(in.WorkspaceDir, in.AttachmentPaths)
		if err != nil {
			return nil, err
		}
	}
	if !in.SendDraft && strings.TrimSpace(in.Body) == "" && len(attSpecs) == 0 {
		return nil, &CommandError{
			Code:    "BODY_REQUIRED",
			Message: "outbound message must not be empty",
		}
	}
	if in.CreatedAtMs <= 0 {
		in.CreatedAtMs = s.nowMs()
	}

	targets, err := s.ResolveTargets(ctx, in.AgentID, in.RawTarget)
	if err != nil {
		var cmdErr *CommandError
		if errors.As(err, &cmdErr) && cmdErr.Code == "TARGET_NOT_FOUND" && !in.SendDraft {
			opened, openErr := s.tryOpenDM(ctx, in, attSpecs, transport)
			if openErr == nil && opened != nil {
				return opened, nil
			}
			if openErr != nil {
				return nil, openErr
			}
		}
		return nil, err
	}

	for _, c := range targets {
		if err := requireInReach(in.ScopeConversationID, c.ID, in.RawTarget); err != nil {
			return nil, err
		}
		if err := requireApproved(c, in.RawTarget); err != nil {
			return nil, err
		}
	}
	// 0.3 parity: same handle across different bots fans out; duplicate handle on the same bot is ambiguous.
	seenBots := make(map[string]struct{}, len(targets))
	for _, c := range targets {
		botKey := c.ChannelID + "\x00" + c.ChannelIdentity
		if _, dup := seenBots[botKey]; dup {
			return nil, &CommandError{
				Code:    "AMBIGUOUS_TARGET",
				Message: "inbox target resolves to more than one conversation on one bot",
			}
		}
		seenBots[botKey] = struct{}{}
	}

	// Lock hierarchy (strictly acyclic):
	//   Level 0: send:<convID> (serializes concurrent SendMessage calls on the same conversation)
	//   Level 1: inbound:<route>:<agent>:<channel>:<key> (in RecordInbound / tryOpenDM)
	//   Level 2: conv:<convID> (short DB mutations/freshness checks ONLY; NEVER held across network I/O)
	// Releasing conv:<convID> before transport.Send lets inbound replies quoting an already-confirmed
	// chunk persist immediately while subsequent chunks are still in flight (0.3 installed_smoke.py:394-451).
	sendKeys := make([]string, 0, len(targets))
	convKeys := make([]string, 0, len(targets))
	for _, c := range targets {
		sendKeys = append(sendKeys, "send:"+c.ID)
		convKeys = append(convKeys, "conv:"+c.ID)
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}

	type preparedSend struct {
		conv           Conversation
		displayTarget  string
		draft          Draft
		replyToLocalID string
		replyToProvID  string
	}

	var prepared []preparedSend
	var hold *FreshnessHold

	unlockSend := s.lockKeys(sendKeys)
	defer unlockSend()

	unlockConv := s.lockKeys(convKeys)
	convUnlocked := false
	releaseConv := func() {
		if !convUnlocked {
			convUnlocked = true
			unlockConv()
		}
	}
	defer releaseConv()

	// Key in-memory drafts by route + agent + complete resolved target set (0.3 service.py:296)
	// so a broadcast draft for a multi-bot handle is isolated from any individual conversation's draft slot.
	draftKey := draftScopeKey(targets)
	routeKey := storage.RouteKeyFromMeta(storage.RouteMetaFromContext(ctx))
	var sharedDraft Draft
	draftReplaced := false
	if in.SendDraft {
		existing := s.getDraft(routeKey, in.AgentID, draftKey)
		if existing == nil {
			return nil, &CommandError{
				Code:    "NO_DRAFT",
				Message: fmt.Sprintf("no active draft for target: %s", in.RawTarget),
			}
		}
		if len(existing.Attachments) > 0 {
			revalidated, rerr := revalidateDraftAttachments(in.WorkspaceDir, existing.Attachments)
			if rerr != nil {
				return nil, rerr
			}
			existing.Attachments = revalidated
		}
		sharedDraft = *existing
	} else {
		existing := s.getDraft(routeKey, in.AgentID, draftKey)
		draftReplaced = existing != nil
		var snap int64
		if len(targets) == 1 {
			snap, _ = s.FreshnessSnapshot(targets[0].ID)
		}
		sharedDraft = Draft{
			AgentID:        in.AgentID,
			ConversationID: draftKey,
			Target:         strings.TrimSpace(in.RawTarget),
			Body:           in.Body,
			ReplyToID:      strings.TrimSpace(in.ReplyToID),
			Attachments:    attSpecs,
			SnapshotSeq:    snap,
			UpdatedAt:      s.nowMs(),
		}
		s.saveDraft(routeKey, sharedDraft)
	}

	for _, c := range targets {
		freshConv, gerr := s.getConversationQ(ctx, db, db.SQL, in.AgentID, c.ID)
		if gerr != nil {
			return nil, gerr
		}
		if freshConv == nil {
			return nil, &CommandError{
				Code:    "TARGET_NOT_FOUND",
				Message: fmt.Sprintf("inbox target does not resolve to an owned session: %s", in.RawTarget),
			}
		}
		if err := requireApproved(*freshConv, in.RawTarget); err != nil {
			return nil, err
		}
		c = *freshConv

		displayTarget, derr := s.displayTargetQ(ctx, db, db.SQL, c)
		if derr != nil {
			return nil, derr
		}
		draft := sharedDraft
		draft.ConversationID = c.ID
		draft.Target = displayTarget

		// Freshness check strictly on notifying inbound messages (0.3 operations.py:218-285).
		h, _, ferr := s.checkFreshnessQ(ctx, db, db.SQL, c, displayTarget, draftReplaced)
		if ferr != nil {
			return nil, ferr
		}
		if h != nil {
			// Retain only the first hold to present to the caller; do NOT advance freshness
			// for other held targets whose context is not returned in this response.
			if hold == nil {
				hold = h
			}
			continue
		}

		replyLocal, replyProv, rerr := s.resolveOutboundReplyQ(ctx, db, db.SQL, c.ID, draft.ReplyToID)
		if rerr != nil {
			return nil, rerr
		}
		prepared = append(prepared, preparedSend{
			conv:           c,
			displayTarget:  displayTarget,
			draft:          draft,
			replyToLocalID: replyLocal,
			replyToProvID:  replyProv,
		})
	}
	if hold != nil {
		s.ObserveFreshness(hold.ConversationID, hold.CurrentInboundSeq)
		if len(targets) > 1 {
			hold.Target = in.RawTarget
		}
		return &SendOutcome{
			Status:        "freshness_hold",
			Target:        hold.Target,
			FreshnessHold: hold,
			DraftSaved:    true,
		}, nil
	}

	// Release conv:<id> locks BEFORE network transmission (while still holding send:<id>
	// so concurrent sends to this conversation remain serialized). Inbound replies referencing
	// already-confirmed chunks can now persist immediately while later chunks are still sending.
	releaseConv()

	type deliveryItemResult struct {
		convID        string
		channelID     string
		displayTarget string
		body          string
		replyToID     string
		attachments   []AttachmentSpec
		providerIDs   []string
		state         string
		reached       bool
		outcome       *SendOutcome
		cmdErr        *CommandError
		fatalErr      error
	}
	results := make([]deliveryItemResult, len(prepared))

	deliverOne := func(idx int, p preparedSend) {
		attPaths := make([]string, 0, len(p.draft.Attachments))
		attByPath := make(map[string]AttachmentSpec, len(p.draft.Attachments))
		for _, a := range p.draft.Attachments {
			attPaths = append(attPaths, a.AbsPath)
			attByPath[a.AbsPath] = a
		}
		outboundID := uuid.NewV7().String()
		var (
			partMu         sync.Mutex
			persistedParts []*Message
			partIDsAll     []string
			partPersistErr error
		)
		sendReq := channel.SendRequest{
			Target:          p.conv.DeliveryTarget(),
			TargetKind:      p.conv.Kind,
			Body:            p.draft.Body,
			ReplyToID:       p.replyToProvID,
			AttachmentPaths: attPaths,
			OnDelivery: func(part channel.DeliveredPart) error {
				partState := normalizePartState(part)
				pIDs := collectPartProviderIDs(part)
				if !reachedPeer(partState, pIDs, part.ProviderThreadID) {
					return nil
				}
				partMu.Lock()
				defer partMu.Unlock()
				if partPersistErr != nil {
					return partPersistErr
				}
				msgID := outboundID
				if len(persistedParts) > 0 {
					msgID = uuid.NewV7().String()
				}
				partDraft := p.draft
				partDraft.Body = part.Body
				partDraft.Attachments = selectPartAttachments(part.AttachmentPaths, attByPath)
				meta := map[string]any{
					"outbound_send_id": outboundID,
					"outbound_part": map[string]any{
						"index": part.Index,
						"id":    part.ID,
					},
				}
				partRes := channel.SendResult{
					Status:           partState,
					IDs:              pIDs,
					ProviderThreadID: part.ProviderThreadID,
					Error:            part.Error,
				}
				commitCtx, cancelCommit := deliveryCommitContext(ctx)
				unlockPart := s.lockKey("conv:" + p.conv.ID)
				msg, perr := s.persistOutbound(commitCtx, db, p.conv, p.displayTarget, in.AgentName, partDraft, p.replyToLocalID, partState, partRes, in.CreatedAtMs, msgID, meta)
				unlockPart()
				cancelCommit()
				if perr != nil {
					partPersistErr = perr
					return perr
				}
				persistedParts = append(persistedParts, msg)
				partIDsAll = append(partIDsAll, pIDs...)
				return nil
			},
		}
		sendRes, sendErr := channel.SendWithRetry(ctx, s.wheel, s.sendRetryPolicy(), sendReq, func(aCtx context.Context, aReq channel.SendRequest) (channel.SendResult, error) {
			return transport.Send(aCtx, p.conv.ChannelID, aReq)
		})
		state, cmdErr := classifySendOutcome(sendRes, sendErr)

		partMu.Lock()
		parts := slices.Clone(persistedParts)
		allIDs := slices.Clone(partIDsAll)
		pErr := partPersistErr
		partMu.Unlock()
		if pErr != nil {
			results[idx] = deliveryItemResult{
				convID:        p.conv.ID,
				channelID:     p.conv.ChannelID,
				displayTarget: p.displayTarget,
				body:          p.draft.Body,
				replyToID:     p.draft.ReplyToID,
				attachments:   slices.Clone(p.draft.Attachments),
				providerIDs:   allIDs,
				state:         DeliveryFailed,
				fatalErr:      pErr,
			}
			return
		}
		if len(allIDs) == 0 {
			allIDs = slices.Clone(sendRes.IDs)
		}

		var persisted *Message
		didReach := len(parts) > 0 || reachedPeer(state, sendRes.IDs, sendRes.ProviderThreadID)
		if len(parts) > 0 {
			// 0.3 parity (service.py:817-839): preserve each delivered part's own delivery_state
			// and attach overall outbound_delivery metadata onto the first part.
			first := parts[0]
			updatedMeta := maps.Clone(first.Metadata)
			if updatedMeta == nil {
				updatedMeta = make(map[string]any)
			}
			updatedMeta["outbound_delivery"] = map[string]any{
				"state":         state,
				"error_message": strings.TrimSpace(sendRes.Error),
			}
			first.Metadata = updatedMeta
			commitCtx, cancelCommit := deliveryCommitContext(ctx)
			unlockMeta := s.lockKey("conv:" + p.conv.ID)
			_, uerr := execSQL(commitCtx, db, db.SQL,
				`UPDATE messages SET metadata_json = ? WHERE id = ?`,
				encodeJSONMap(updatedMeta), first.ID,
			)
			unlockMeta()
			cancelCommit()
			if uerr != nil {
				results[idx] = deliveryItemResult{
					convID:        p.conv.ID,
					channelID:     p.conv.ChannelID,
					displayTarget: p.displayTarget,
					body:          p.draft.Body,
					replyToID:     p.draft.ReplyToID,
					attachments:   slices.Clone(p.draft.Attachments),
					providerIDs:   allIDs,
					state:         DeliveryFailed,
					fatalErr:      uerr,
				}
				return
			}
			persisted = first
		} else if didReach {
			// Single-shot channel (no per-part callbacks): persist only when delivery reached the peer
			// (0.3 _reached_the_peer parity: messages that never left are not recorded in conversation history).
			commitCtx, cancelCommit := deliveryCommitContext(ctx)
			unlockCommit := s.lockKey("conv:" + p.conv.ID)
			msg, perr := s.persistOutbound(commitCtx, db, p.conv, p.displayTarget, in.AgentName, p.draft, p.replyToLocalID, state, sendRes, in.CreatedAtMs, outboundID, nil)
			unlockCommit()
			cancelCommit()
			if perr != nil {
				results[idx] = deliveryItemResult{
					convID:        p.conv.ID,
					channelID:     p.conv.ChannelID,
					displayTarget: p.displayTarget,
					body:          p.draft.Body,
					replyToID:     p.draft.ReplyToID,
					attachments:   slices.Clone(p.draft.Attachments),
					providerIDs:   allIDs,
					state:         DeliveryFailed,
					fatalErr:      perr,
				}
				return
			}
			persisted = msg
		}

		out := &SendOutcome{
			Status:      state,
			Target:      p.displayTarget,
			Message:     persisted,
			ProviderIDs: allIDs,
		}
		if persisted != nil {
			out.MessageID = persisted.ID
		}
		results[idx] = deliveryItemResult{
			convID:        p.conv.ID,
			channelID:     p.conv.ChannelID,
			displayTarget: p.displayTarget,
			body:          p.draft.Body,
			replyToID:     p.draft.ReplyToID,
			attachments:   slices.Clone(p.draft.Attachments),
			providerIDs:   allIDs,
			state:         state,
			reached:       didReach,
			outcome:       out,
			cmdErr:        cmdErr,
		}
	}

	if len(prepared) == 1 {
		deliverOne(0, prepared[0])
	} else {
		var wg sync.WaitGroup
		for i, p := range prepared {
			wg.Go(func() {
				deliverOne(i, p)
			})
		}
		wg.Wait()
	}

	var (
		firstOutcome  *SendOutcome
		reached       []string
		firstFailure  *CommandError
		firstFatalErr error
		deliveries    = make([]TargetDeliveryOutcome, 0, len(results))
		allConfirmed  = len(prepared) > 0
	)
	for _, r := range results {
		if r.fatalErr != nil {
			allConfirmed = false
			if firstFatalErr == nil {
				firstFatalErr = r.fatalErr
			}
			deliveries = append(deliveries, TargetDeliveryOutcome{
				ConversationID: r.convID,
				ChannelID:      r.channelID,
				Target:         r.displayTarget,
				Status:         DeliveryFailed,
				ProviderIDs:    r.providerIDs,
				Body:           r.body,
				ReplyToID:      r.replyToID,
				Attachments:    r.attachments,
				ErrorCode:      "STORAGE_ERROR",
				ErrorMessage:   r.fatalErr.Error(),
			})
			continue
		}
		td := TargetDeliveryOutcome{
			ConversationID: r.convID,
			ChannelID:      r.channelID,
			Target:         r.displayTarget,
			Status:         r.state,
			Body:           r.body,
			ReplyToID:      r.replyToID,
			Attachments:    r.attachments,
		}
		if r.outcome != nil {
			td.MessageID = r.outcome.MessageID
			td.ProviderIDs = r.outcome.ProviderIDs
		}
		if r.cmdErr != nil {
			td.ErrorCode = r.cmdErr.Code
			td.ErrorMessage = r.cmdErr.Message
		}
		deliveries = append(deliveries, td)
		if r.reached {
			reached = append(reached, r.displayTarget)
		}
		if r.state != DeliverySent && r.state != DeliveryQueued {
			allConfirmed = false
		}
		if r.cmdErr != nil && firstFailure == nil {
			firstFailure = r.cmdErr
		}
		if firstOutcome == nil && r.outcome != nil {
			firstOutcome = r.outcome
		}
	}
	if allConfirmed && firstFailure == nil && firstFatalErr == nil {
		s.deleteDraft(routeKey, in.AgentID, draftKey)
	}

	if firstFatalErr != nil {
		// Retain all per-target delivery outcomes (including any other broadcast target
		// that succeeded and persisted) so callers and audit logs never lose delivered results.
		return nil, &CommandError{
			Code:       "STORAGE_ERROR",
			Message:    firstFatalErr.Error(),
			Deliveries: deliveries,
		}
	}

	if firstFailure != nil {
		if len(reached) > 0 && len(targets) > 1 {
			return nil, &CommandError{
				Code:       firstFailure.Code,
				Message:    fmt.Sprintf("%s Already reached %s.", firstFailure.Message, strings.Join(reached, ", ")),
				NextAction: strings.TrimSpace(firstFailure.NextAction + " A resend reaches the conversations already reached again."),
				Deliveries: deliveries,
			}
		}
		cp := *firstFailure
		cp.Deliveries = deliveries
		return nil, &cp
	}
	if firstOutcome != nil {
		firstOutcome.Deliveries = deliveries
	}
	return firstOutcome, nil
}

// tryOpenDM opens a brand-new DM conversation towards a previously observed known sender
// (human OR agent, fixing P0 #10) when in agent-scoped (`dangerous_individual`) mode.
// Persists the conversation + outbound message ONLY if delivery reached the peer!
func (s *Store) tryOpenDM(ctx context.Context, in SendInput, attSpecs []AttachmentSpec, transport ChannelTransport) (*SendOutcome, error) {
	if in.ScopeConversationID != "" {
		return nil, nil // session-scoped actor cannot open new conversations
	}
	raw := strings.TrimSpace(in.RawTarget)
	if !strings.HasPrefix(raw, "dm:@") || len(raw) <= 4 {
		return nil, nil
	}
	token := strings.TrimSpace(raw[4:])
	known, err := s.FindKnownSender(ctx, in.AgentID, token)
	if err != nil || known == nil {
		return nil, err
	}
	resolvedTarget, convKey, err := transport.ResolveDM(ctx, known.ChannelID, raw, channel.DMResolveContact{
		SenderID:     known.SenderID,
		SenderHandle: known.SenderHandle,
		SenderName:   known.SenderName,
		SenderType:   known.SenderType,
	})
	if err != nil {
		return nil, &CommandError{Code: "DM_RESOLVE_FAILED", Message: err.Error()}
	}
	if strings.TrimSpace(convKey) == "" {
		convKey = strings.TrimSpace(resolvedTarget)
	}
	if strings.TrimSpace(resolvedTarget) == "" {
		resolvedTarget = convKey
	}
	if convKey == "" {
		return nil, nil
	}

	// Serialize concurrent first-time DM opens with a dedicated dmopen lock while releasing
	// the inbound key lock before transport.Send so inbound replies to part 1 aren't blocked.
	inbKey := inboundLockKey(ctx, in.AgentID, known.ChannelID, convKey)
	unlockOpen := s.lockKey("dmopen:" + inbKey)
	unlocked := false
	releaseOpen := func() {
		if !unlocked {
			unlocked = true
			unlockOpen()
		}
	}
	defer releaseOpen()

	// Check if a conversation already exists under this resolved key (e.g., under a different handle).
	unlockCheck := s.lockKey(inbKey)
	existing, err := s.GetConversationByKey(ctx, in.AgentID, known.ChannelID, convKey)
	if err != nil {
		unlockCheck()
		return nil, err
	}
	if existing != nil {
		if existing.ProviderTarget == "" && resolvedTarget != "" {
			if db, dbErr := s.db(ctx); dbErr == nil {
				unlockConv := s.lockKey("conv:" + existing.ID)
				_, _ = execSQL(ctx, db, db.SQL,
					`UPDATE conversations SET provider_target = ?, updated_at = ? WHERE id = ?`,
					resolvedTarget, s.nowMs(), existing.ID,
				)
				unlockConv()
			}
		}
		unlockCheck()
		releaseOpen()
		rewritten := in
		rewritten.RawTarget = existing.CanonicalTarget()
		return s.SendMessage(ctx, rewritten, transport)
	}
	unlockCheck()

	attPaths := make([]string, 0, len(attSpecs))
	attByPath := make(map[string]AttachmentSpec, len(attSpecs))
	for _, a := range attSpecs {
		attPaths = append(attPaths, a.AbsPath)
		attByPath[a.AbsPath] = a
	}
	handle := known.SenderHandle
	if handle == "" {
		handle = token
	}
	outboundID := uuid.NewV7().String()
	var (
		dmPartMu        sync.Mutex
		dmOpenedConv    *Conversation
		dmDisplayTarget string
		dmParts         []*Message
		dmPartIDs       []string
		dmPersistErr    error
	)
	openConvAndPersistPart := func(commitCtx context.Context, db *storage.DB, partState string, partRes channel.SendResult, partDraft Draft, msgID string, meta map[string]any) (*Message, error) {
		nowMs := s.nowMs()
		if dmOpenedConv == nil {
			unlockInb := s.lockKey(inbKey)
			defer unlockInb()

			// If an inbound message created this DM conversation while part 1 was in flight, reuse it.
			if raced, rerr := s.getConversationByKeyQ(commitCtx, db, db.SQL, in.AgentID, known.ChannelID, convKey); rerr != nil {
				return nil, rerr
			} else if raced != nil {
				unlockConv := s.lockKey("conv:" + raced.ID)
				defer unlockConv()
				displayTarget, derr := s.displayTargetQ(commitCtx, db, db.SQL, *raced)
				if derr != nil {
					return nil, derr
				}
				partDraft.ConversationID = raced.ID
				partDraft.Target = displayTarget
				msg, perr := s.persistOutbound(commitCtx, db, *raced, displayTarget, in.AgentName, partDraft, "", partState, partRes, in.CreatedAtMs, msgID, meta)
				if perr != nil {
					return nil, perr
				}
				dmOpenedConv = raced
				dmDisplayTarget = displayTarget
				return msg, nil
			}

			targetVal := resolvedTarget
			if strings.TrimSpace(partRes.ProviderThreadID) != "" {
				targetVal = strings.TrimSpace(partRes.ProviderThreadID)
			}
			conv := Conversation{
				ID:              uuid.NewV7().String(),
				AgentID:         in.AgentID,
				ChannelID:       known.ChannelID,
				ConversationKey: convKey,
				ProviderTarget:  targetVal,
				Kind:            KindDM,
				DisplayName:     known.SenderName,
				TargetHandle:    handle,
				TargetHandleKey: strings.ToLower(handle),
				ChannelIdentity: known.ChannelIdentity,
				ReviewStatus:    ReviewApproved, // 0.3 parity: self-opened DM towards known sender is auto-approved
				Following:       true,
				CreatedAt:       nowMs,
				UpdatedAt:       nowMs,
			}
			conv.Target = DisplayTarget(KindDM, conv.ID, conv.DisplayName, conv.TargetHandle, true)

			tx, err := db.SQL.BeginTx(commitCtx, nil)
			if err != nil {
				return nil, err
			}
			defer func() { _ = tx.Rollback() }()
			if err := s.insertConversationTx(commitCtx, db, tx, conv); err != nil {
				return nil, err
			}
			displayTarget, err := s.displayTargetQ(commitCtx, db, tx, conv)
			if err != nil {
				return nil, err
			}
			if displayTarget != conv.Target {
				conv.Target = displayTarget
				if _, err := execSQL(commitCtx, db, tx, `UPDATE conversations SET target = ? WHERE id = ?`, conv.Target, conv.ID); err != nil {
					return nil, err
				}
			}
			partDraft.ConversationID = conv.ID
			partDraft.Target = displayTarget
			msg, err := s.persistOutboundTx(commitCtx, db, tx, conv, displayTarget, in.AgentName, partDraft, "", partState, partRes, in.CreatedAtMs, msgID, meta)
			if err != nil {
				return nil, err
			}
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			dmOpenedConv = &conv
			dmDisplayTarget = displayTarget
			return msg, nil
		}
		unlockConv := s.lockKey("conv:" + dmOpenedConv.ID)
		defer unlockConv()
		partDraft.ConversationID = dmOpenedConv.ID
		partDraft.Target = dmDisplayTarget
		return s.persistOutbound(commitCtx, db, *dmOpenedConv, dmDisplayTarget, in.AgentName, partDraft, "", partState, partRes, in.CreatedAtMs, msgID, meta)
	}

	dmReq := channel.SendRequest{
		Target:          resolvedTarget,
		TargetKind:      KindDM,
		Body:            in.Body,
		AttachmentPaths: attPaths,
		OnDelivery: func(part channel.DeliveredPart) error {
			partState := normalizePartState(part)
			pIDs := collectPartProviderIDs(part)
			if !reachedPeer(partState, pIDs, part.ProviderThreadID) {
				return nil
			}
			dmPartMu.Lock()
			defer dmPartMu.Unlock()
			if dmPersistErr != nil {
				return dmPersistErr
			}
			commitCtx, cancelCommit := deliveryCommitContext(ctx)
			defer cancelCommit()
			db, dberr := s.db(commitCtx)
			if dberr != nil {
				dmPersistErr = dberr
				return dberr
			}
			msgID := outboundID
			if len(dmParts) > 0 {
				msgID = uuid.NewV7().String()
			}
			partDraft := Draft{
				AgentID:     in.AgentID,
				Body:        part.Body,
				Attachments: selectPartAttachments(part.AttachmentPaths, attByPath),
				UpdatedAt:   s.nowMs(),
			}
			meta := map[string]any{
				"outbound_send_id": outboundID,
				"outbound_part": map[string]any{
					"index": part.Index,
					"id":    part.ID,
				},
			}
			partRes := channel.SendResult{
				Status:           partState,
				IDs:              pIDs,
				ProviderThreadID: part.ProviderThreadID,
				Error:            part.Error,
			}
			msg, perr := openConvAndPersistPart(commitCtx, db, partState, partRes, partDraft, msgID, meta)
			if perr != nil {
				dmPersistErr = perr
				return perr
			}
			dmParts = append(dmParts, msg)
			dmPartIDs = append(dmPartIDs, pIDs...)
			return nil
		},
	}
	sendRes, sendErr := channel.SendWithRetry(ctx, s.wheel, s.sendRetryPolicy(), dmReq, func(aCtx context.Context, aReq channel.SendRequest) (channel.SendResult, error) {
		return transport.Send(aCtx, known.ChannelID, aReq)
	})
	state, cmdErr := classifySendOutcome(sendRes, sendErr)

	dmPartMu.Lock()
	parts := slices.Clone(dmParts)
	allIDs := slices.Clone(dmPartIDs)
	displayTarget := dmDisplayTarget
	pErr := dmPersistErr
	dmPartMu.Unlock()
	if pErr != nil {
		return nil, pErr
	}
	if len(allIDs) == 0 {
		allIDs = slices.Clone(sendRes.IDs)
	}

	if len(parts) > 0 {
		first := parts[0]
		updatedMeta := maps.Clone(first.Metadata)
		if updatedMeta == nil {
			updatedMeta = make(map[string]any)
		}
		updatedMeta["outbound_delivery"] = map[string]any{
			"state":         state,
			"error_message": strings.TrimSpace(sendRes.Error),
		}
		first.Metadata = updatedMeta
		commitCtx, cancelCommit := deliveryCommitContext(ctx)
		if db, dberr := s.db(commitCtx); dberr == nil {
			_, _ = execSQL(commitCtx, db, db.SQL,
				`UPDATE messages SET metadata_json = ? WHERE id = ?`,
				encodeJSONMap(updatedMeta), first.ID,
			)
		}
		cancelCommit()
		td := TargetDeliveryOutcome{
			ConversationID: first.ConversationID,
			ChannelID:      known.ChannelID,
			Target:         displayTarget,
			Status:         state,
			MessageID:      first.ID,
			ProviderIDs:    allIDs,
			Body:           in.Body,
			ReplyToID:      in.ReplyToID,
			Attachments:    slices.Clone(attSpecs),
		}
		if cmdErr != nil {
			td.ErrorCode = cmdErr.Code
			td.ErrorMessage = cmdErr.Message
			cp := *cmdErr
			cp.Deliveries = []TargetDeliveryOutcome{td}
			return nil, &cp
		}
		return &SendOutcome{
			Status:      state,
			Target:      displayTarget,
			Message:     first,
			MessageID:   first.ID,
			ProviderIDs: allIDs,
			Deliveries:  []TargetDeliveryOutcome{td},
		}, nil
	}

	if !reachedPeer(state, sendRes.IDs, sendRes.ProviderThreadID) {
		td := TargetDeliveryOutcome{
			ChannelID: known.ChannelID,
			Target:    raw,
			Status:    state,
		}
		if cmdErr != nil {
			td.ErrorCode = cmdErr.Code
			td.ErrorMessage = cmdErr.Message
			cp := *cmdErr
			cp.Deliveries = []TargetDeliveryOutcome{td}
			return nil, &cp
		}
		return &SendOutcome{Status: state, Target: raw, Deliveries: []TargetDeliveryOutcome{td}}, nil
	}

	// Delivery reached the peer without per-part callbacks — persist auto-approved DM conversation
	// and outbound message atomically under a separately bounded non-canceled context.
	commitCtx, cancelCommit := deliveryCommitContext(ctx)
	defer cancelCommit()

	db, err := s.db(commitCtx)
	if err != nil {
		return nil, err
	}
	draft := Draft{
		AgentID:     in.AgentID,
		Body:        in.Body,
		Attachments: attSpecs,
		UpdatedAt:   s.nowMs(),
	}
	msg, err := openConvAndPersistPart(commitCtx, db, state, sendRes, draft, outboundID, nil)
	if err != nil {
		return nil, err
	}
	if cmdErr != nil {
		return nil, cmdErr
	}
	return &SendOutcome{
		Status:      state,
		Target:      dmDisplayTarget,
		Message:     msg,
		MessageID:   msg.ID,
		ProviderIDs: allIDs,
	}, nil
}

func (s *Store) persistOutbound(
	ctx context.Context,
	db *storage.DB,
	conv Conversation,
	displayTarget, agentName string,
	draft Draft,
	replyToLocalID, deliveryState string,
	sendRes channel.SendResult,
	createdAtMs int64,
	msgID string,
	metadata map[string]any,
) (*Message, error) {
	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	msg, err := s.persistOutboundTx(ctx, db, tx, conv, displayTarget, agentName, draft, replyToLocalID, deliveryState, sendRes, createdAtMs, msgID, metadata)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return msg, nil
}

func (s *Store) persistOutboundTx(
	ctx context.Context,
	db *storage.DB,
	tx *sql.Tx,
	conv Conversation,
	displayTarget, agentName string,
	draft Draft,
	replyToLocalID, deliveryState string,
	sendRes channel.SendResult,
	createdAtMs int64,
	msgID string,
	metadata map[string]any,
) (*Message, error) {
	seq, err := s.nextSeqTx(ctx, db, tx, conv.ID)
	if err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	provID := ""
	if len(sendRes.IDs) > 0 {
		provID = strings.TrimSpace(sendRes.IDs[0])
	}
	if msgID == "" {
		msgID = uuid.NewV7().String()
	}
	msg := Message{
		ID:              msgID,
		ConversationID:  conv.ID,
		AgentID:         conv.AgentID,
		Seq:             seq,
		Target:          displayTarget,
		ProviderMsgID:   provID,
		ProviderMsgIDs:  slices.Clone(sendRes.IDs),
		SenderType:      SenderAgent,
		Body:            draft.Body,
		ReplyToID:       replyToLocalID,
		NotifiesRuntime: false,
		IsOutbound:      true,
		DeliveryState:   deliveryState,
		ErrorMessage:    strings.TrimSpace(sendRes.Error),
		Metadata:        maps.Clone(metadata),
		CreatedAt:       createdAtMs,
	}
	if err := s.insertMessageTx(ctx, db, tx, msg); err != nil {
		return nil, err
	}
	for _, spec := range draft.Attachments {
		att := Attachment{
			ID:             uuid.NewV7().String(),
			MessageID:      msg.ID,
			ConversationID: conv.ID,
			Filename:       spec.Filename,
			ContentType:    spec.ContentType,
			SizeBytes:      spec.SizeBytes,
			SHA256:         spec.SHA256,
			LocalPath:      spec.RelativePath,
			Status:         "ready",
			CreatedAt:      nowMs,
		}
		if err := s.insertAttachmentTx(ctx, db, tx, att); err != nil {
			return nil, err
		}
		msg.Attachments = append(msg.Attachments, att)
	}

	if _, err := execSQL(ctx, db, tx,
		`UPDATE conversations SET latest_seq = ?, last_outbound_at = ?, updated_at = ? WHERE id = ?`,
		seq, nowMs, nowMs, conv.ID,
	); err != nil {
		return nil, err
	}
	return &msg, nil
}

func (s *Store) checkFreshnessQ(
	ctx context.Context,
	db *storage.DB,
	q queryRunner,
	conv Conversation,
	displayTarget string,
	draftReplaced bool,
) (*FreshnessHold, int64, error) {
	snap, hasSnap := s.FreshnessSnapshot(conv.ID)
	var afterSeq int64
	if hasSnap {
		afterSeq = snap
	}
	return s.checkFreshnessAgainstSeqQ(ctx, db, q, conv, displayTarget, afterSeq, draftReplaced)
}

func (s *Store) checkFreshnessAgainstSeqQ(
	ctx context.Context,
	db *storage.DB,
	q queryRunner,
	conv Conversation,
	displayTarget string,
	snapshotSeq int64,
	draftReplaced bool,
) (*FreshnessHold, int64, error) {
	var currentSeq int64
	if err := queryRowSQL(ctx, db, q,
		`SELECT COALESCE(MAX(seq), 0) FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1`,
		conv.ID,
	).Scan(&currentSeq); err != nil {
		return nil, 0, err
	}
	if currentSeq == 0 || currentSeq <= snapshotSeq {
		return nil, currentSeq, nil
	}

	var newerTotal int
	if err := queryRowSQL(ctx, db, q,
		`SELECT COUNT(*) FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1 AND seq > ?`,
		conv.ID, snapshotSeq,
	).Scan(&newerTotal); err != nil {
		return nil, 0, err
	}

	rows, err := querySQL(ctx, db, q,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1 AND seq > ?
		 ORDER BY seq DESC LIMIT 20`,
		conv.ID, snapshotSeq,
	)
	if err != nil {
		return nil, 0, err
	}
	var newer []Message
	for rows.Next() {
		m, scanErr := scanMessage(rows)
		if scanErr != nil {
			rows.Close()
			return nil, 0, scanErr
		}
		m.Target = displayTarget
		newer = append(newer, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	slices.Reverse(newer)

	if err := s.loadAttachments(ctx, db, q, newer); err != nil {
		return nil, 0, err
	}
	refs, err := s.resolveReferencedMessagesQ(ctx, db, q, conv.ID, newer, displayTarget)
	if err != nil {
		return nil, 0, err
	}

	return &FreshnessHold{
		Target:             displayTarget,
		ConversationID:     conv.ID,
		Messages:           newer,
		ReferencedMessages: refs,
		NewerTotal:         newerTotal,
		SnapshotSeq:        snapshotSeq,
		CurrentInboundSeq:  currentSeq,
		DraftReplaced:      draftReplaced,
	}, currentSeq, nil
}

func (s *Store) resolveOutboundReplyQ(ctx context.Context, db *storage.DB, q queryRunner, convID, replyToID string) (string, string, error) {
	if replyToID == "" {
		return "", "", nil
	}
	row := queryRowSQL(ctx, db, q,
		`SELECT id, provider_msg_id FROM messages
		 WHERE conversation_id = ? AND id = ?
		   AND (is_outbound = 0 OR delivery_state IN ('', 'sent', 'queued'))`,
		convID, replyToID,
	)
	var id, provID string
	err := row.Scan(&id, &provID)
	if errors.Is(err, sql.ErrNoRows) {
		// 0.3 parity (operations.py:336-350): drop unresolvable cross-conversation reply ID on both sides.
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	return id, provID, nil
}

func (s *Store) getDraft(routeKey, agentID, scopeKey string) *Draft {
	s.draftsMu.Lock()
	d, ok := s.drafts[draftMapKey{routeKey: routeKey, agentID: agentID, scopeKey: scopeKey}]
	s.draftsMu.Unlock()
	if !ok {
		return nil
	}
	d.Attachments = slices.Clone(d.Attachments)
	return &d
}

func (s *Store) saveDraft(routeKey string, d Draft) {
	d.Attachments = slices.Clone(d.Attachments)
	s.draftsMu.Lock()
	s.drafts[draftMapKey{routeKey: routeKey, agentID: d.AgentID, scopeKey: d.ConversationID}] = d
	s.draftsMu.Unlock()
}

func (s *Store) deleteDraft(routeKey, agentID, scopeKey string) {
	s.draftsMu.Lock()
	delete(s.drafts, draftMapKey{routeKey: routeKey, agentID: agentID, scopeKey: scopeKey})
	s.draftsMu.Unlock()
}

// draftScopeKey builds a deterministic storage key for the complete resolved target set,
// keeping single-conversation drafts on conv.ID and multi-target broadcast drafts isolated.
func draftScopeKey(targets []Conversation) string {
	if len(targets) == 1 {
		return targets[0].ID
	}
	ids := make([]string, 0, len(targets))
	for _, c := range targets {
		ids = append(ids, c.ID)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
	return "set:" + hex.EncodeToString(sum[:20])
}

func classifySendOutcome(res channel.SendResult, err error) (string, *CommandError) {
	var outcomeErr *channel.SendOutcomeError
	if errors.As(err, &outcomeErr) {
		fallback := sendErrorForState(outcomeErr.Status, outcomeErr.Message)
		code := strings.TrimSpace(outcomeErr.Code)
		if code == "" {
			code = fallback.Code
		}
		msg := strings.TrimSpace(outcomeErr.Message)
		if msg == "" {
			msg = fallback.Message
		}
		next := strings.TrimSpace(outcomeErr.NextAction)
		if next == "" {
			next = fallback.NextAction
		}
		return outcomeErr.Status, &CommandError{
			Code:       code,
			Message:    msg,
			NextAction: next,
		}
	}
	state := strings.ToLower(strings.TrimSpace(res.Status))
	if err != nil {
		if state == "" || state == DeliverySent || state == DeliveryQueued {
			state = DeliveryFailed
		}
		msg := strings.TrimSpace(res.Error)
		if msg == "" {
			msg = err.Error()
		}
		return state, sendErrorForState(state, msg)
	}
	switch state {
	case "", DeliverySent:
		return DeliverySent, nil
	case DeliveryQueued:
		return DeliveryQueued, nil
	case DeliveryPartial, DeliveryUnknown, DeliveryFailed:
		return state, sendErrorForState(state, strings.TrimSpace(res.Error))
	default:
		return DeliverySent, nil
	}
}

func sendErrorForState(state, detail string) *CommandError {
	switch state {
	case DeliveryPartial:
		if detail == "" {
			detail = "Message delivery was only partially confirmed."
		}
		return &CommandError{
			Code:       "SEND_PARTIAL",
			Message:    detail,
			NextAction: "Do not retry the complete message automatically; reconcile confirmed delivery first.",
		}
	case DeliveryUnknown:
		if detail == "" {
			detail = "Message delivery outcome is unknown."
		}
		return &CommandError{
			Code:       "SEND_UNKNOWN",
			Message:    detail,
			NextAction: "Reconcile channel delivery before retrying.",
		}
	default:
		if detail == "" {
			detail = "Message delivery failed."
		}
		return &CommandError{
			Code:       "SEND_FAILED",
			Message:    detail,
			NextAction: "Fix the provider error before retrying.",
		}
	}
}

func reachedPeer(state string, providerIDs []string, providerThreadID string) bool {
	switch state {
	case DeliverySent, DeliveryQueued, DeliveryPartial:
		return true
	default:
		return len(providerIDs) > 0 || strings.TrimSpace(providerThreadID) != ""
	}
}

func normalizePartState(part channel.DeliveredPart) string {
	st := strings.ToLower(strings.TrimSpace(part.Status))
	if st != "" {
		return st
	}
	if part.ProviderMsgID != "" || len(part.ProviderMsgIDs) > 0 || strings.TrimSpace(part.ProviderThreadID) != "" {
		return DeliverySent
	}
	return DeliveryFailed
}

func collectPartProviderIDs(part channel.DeliveredPart) []string {
	if len(part.ProviderMsgIDs) > 0 {
		out := make([]string, 0, len(part.ProviderMsgIDs))
		for _, id := range part.ProviderMsgIDs {
			if s := strings.TrimSpace(id); s != "" {
				out = append(out, s)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if s := strings.TrimSpace(part.ProviderMsgID); s != "" {
		return []string{s}
	}
	return nil
}

func selectPartAttachments(paths []string, byAbsPath map[string]AttachmentSpec) []AttachmentSpec {
	if len(paths) == 0 || len(byAbsPath) == 0 {
		return nil
	}
	out := make([]AttachmentSpec, 0, len(paths))
	for _, p := range paths {
		if spec, ok := byAbsPath[p]; ok {
			out = append(out, spec)
			continue
		}
		if clean := filepath.Clean(p); clean != p {
			if spec, ok := byAbsPath[clean]; ok {
				out = append(out, spec)
			}
		}
	}
	return out
}
