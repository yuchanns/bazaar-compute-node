package conversation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// RecordInbound persists an inbound channel message with full 0.3 semantics:
//   - Auto-creates parent group conversations for topics/threads and inherits approved review status.
//   - Suppresses silent outbound echoes already persisted with matching provider IDs.
//   - Deduplicates repeated (conversation_id, provider_msg_id, edit_version) deliveries.
//   - Defaults group/thread following to (kind == dm || mentions_agent); re-follows on subsequent @mention.
//   - Reopens denied conversations back to pending when a new non-silent inbound message arrives.
//   - Resolves provider reply_to_id and edit_of_id to local host message UUIDs (checking multi-chunk provider_msg_ids_json).
//   - Computes notifies_runtime strictly and records notification_requested in metadata_json for activate_pending_inbound.
func (s *Store) RecordInbound(
	ctx context.Context,
	agentID, channelID, channelIdentity string,
	ev channel.InboundEvent,
	defaultReview string,
) (*RecordInboundResult, error) {
	if strings.TrimSpace(agentID) == "" {
		return nil, errors.New("conversation: agentID is required")
	}
	if strings.TrimSpace(channelID) == "" {
		return nil, errors.New("conversation: channelID is required")
	}
	convKey := strings.TrimSpace(ev.ConversationKey)
	rawTarget := strings.TrimSpace(ev.Target)
	if convKey == "" {
		convKey = rawTarget
	}
	if convKey == "" {
		return nil, errors.New("conversation: inbound event missing conversationKey and target")
	}
	providerTarget := rawTarget
	if providerTarget == "" {
		providerTarget = convKey
	}

	openingReview := ReviewPending
	if strings.TrimSpace(defaultReview) != "" {
		norm, err := NormalizeReviewStatus(defaultReview)
		if err != nil {
			return nil, err
		}
		openingReview = norm
	}
	if ev.Meta != nil {
		if rawRev, ok := ev.Meta["review"].(string); ok && strings.EqualFold(strings.TrimSpace(rawRev), ReviewApproved) {
			openingReview = ReviewApproved
		}
	}

	kind := normalizeInboundKind(ev)
	senderType := normalizeSenderType(ev.SenderType)
	nowMs := s.nowMs()
	receivedAt := ev.ReceivedAtMs
	if receivedAt <= 0 {
		receivedAt = nowMs
	}
	var providerTimePtr *int64
	msgTime := receivedAt
	if ev.TimestampMs > 0 {
		pt := ev.TimestampMs
		providerTimePtr = &pt
		msgTime = pt
	}
	editVersion := strings.TrimSpace(ev.EditVersion)
	providerMsgID := strings.TrimSpace(ev.ProviderMsgID)

	parentKey := strings.TrimSpace(ev.ParentConversationKey)
	if parentKey == convKey {
		parentKey = ""
	}

	// Lock hierarchy:
	//   Level 1: inbound:<route>:<agent>:<channel>:<key> (serializes conversation creation & key lookup)
	//   Level 2: conv:<id> (shared with SendMessage, CheckMessages, RecordSystemMessage, SetReviewStatus, UnfollowThread)
	lockTargets := []string{inboundLockKey(ctx, agentID, channelID, convKey)}
	if parentKey != "" {
		lockTargets = append(lockTargets, inboundLockKey(ctx, agentID, channelID, parentKey))
	}
	unlock := s.lockKeys(lockTargets)
	defer unlock()

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}

	// Look up any existing conversation rows while holding Level 1 locks so we can acquire
	// shared Level 2 conv:<id> locks BEFORE opening the mutation transaction.
	var convLockKeys []string
	if parentKey != "" {
		if existingParent, perr := s.getConversationByKeyQ(ctx, db, db.SQL, agentID, channelID, parentKey); perr != nil {
			return nil, perr
		} else if existingParent != nil {
			convLockKeys = append(convLockKeys, "conv:"+existingParent.ID)
		}
	}
	if existingConv, cerr := s.getConversationByKeyQ(ctx, db, db.SQL, agentID, channelID, convKey); cerr != nil {
		return nil, cerr
	} else if existingConv != nil {
		convLockKeys = append(convLockKeys, "conv:"+existingConv.ID)
	}
	if len(convLockKeys) > 0 {
		unlockConvs := s.lockKeys(convLockKeys)
		defer unlockConvs()
	}

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("conversation: begin inbound tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Check existing conversation for silent outbound echo & inbound deduplication
	// BEFORE creating/mutating any parent or target conversation (0.3 parity).
	conv, err := s.getConversationByKeyQ(ctx, db, tx, agentID, channelID, convKey)
	if err != nil {
		return nil, err
	}
	if conv != nil {
		if ev.Silent && providerMsgID != "" {
			echo, err := s.findMessageByProviderIDQ(ctx, db, tx, conv.ID, providerMsgID, true)
			if err != nil {
				return nil, err
			}
			if echo != nil && isHistoryDeliveryState(echo.DeliveryState) {
				if err := tx.Commit(); err != nil {
					return nil, err
				}
				return &RecordInboundResult{
					Conversation:        *conv,
					Message:             *echo,
					ConversationCreated: false,
					MessageCreated:      false,
					NotifiesRuntime:     false,
					ShouldReviewReply:   false,
					Deduplicated:        true,
				}, nil
			}
		}
		if providerMsgID != "" {
			existing, err := s.findInboundExactQ(ctx, db, tx, conv.ID, providerMsgID, editVersion)
			if err != nil {
				return nil, err
			}
			if existing != nil {
				if err := tx.Commit(); err != nil {
					return nil, err
				}
				return &RecordInboundResult{
					Conversation:        *conv,
					Message:             *existing,
					ConversationCreated: false,
					MessageCreated:      false,
					NotifiesRuntime:     false,
					ShouldReviewReply:   false,
					Deduplicated:        true,
				}, nil
			}
		}
	}

	// 2. Optional parent group auto-creation for topics/threads.
	var parentConv *Conversation
	if parentKey != "" {
		parentConv, err = s.getConversationByKeyQ(ctx, db, tx, agentID, channelID, parentKey)
		if err != nil {
			return nil, err
		}
		if parentConv == nil {
			pid := uuid.NewV7().String()
			pDisplay := strings.TrimSpace(ev.ParentDisplayName)
			pTarget := DisplayTarget(KindGroup, pid, pDisplay, "", true)
			pProviderTarget := strings.TrimSpace(ev.ParentTarget)
			if pProviderTarget == "" {
				pProviderTarget = parentKey
			}
			pCreated := Conversation{
				ID:              pid,
				AgentID:         agentID,
				ChannelID:       channelID,
				Target:          pTarget,
				ConversationKey: parentKey,
				ProviderTarget:  pProviderTarget,
				Kind:            KindGroup,
				DisplayName:     pDisplay,
				ChannelIdentity: strings.TrimSpace(channelIdentity),
				ReviewStatus:    openingReview,
				Following:       false,
				CreatedAt:       nowMs,
				UpdatedAt:       nowMs,
			}
			if err := s.insertConversationTx(ctx, db, tx, pCreated); err != nil {
				return nil, err
			}
			parentConv = &pCreated
		} else {
			pDisplay := strings.TrimSpace(ev.ParentDisplayName)
			pProv := strings.TrimSpace(ev.ParentTarget)
			displayChanged := pDisplay != "" && parentConv.DisplayName != pDisplay
			provChanged := pProv != "" && parentConv.ProviderTarget != pProv
			if displayChanged || provChanged {
				if displayChanged {
					parentConv.DisplayName = pDisplay
					parentConv.Target = DisplayTarget(KindGroup, parentConv.ID, parentConv.DisplayName, "", true)
				}
				if provChanged {
					parentConv.ProviderTarget = pProv
				}
				parentConv.UpdatedAt = nowMs
				if _, err := execSQL(ctx, db, tx,
					`UPDATE conversations SET display_name = ?, target = ?, provider_target = ?, updated_at = ? WHERE id = ?`,
					parentConv.DisplayName, parentConv.Target, parentConv.ProviderTarget, parentConv.UpdatedAt, parentConv.ID,
				); err != nil {
					return nil, err
				}
			}
		}
	}

	// 3. Create target conversation if new.
	convCreated := false
	targetHandle := ""
	if kind == KindDM {
		targetHandle = strings.TrimSpace(strings.TrimPrefix(ev.SenderHandle, "@"))
	}
	displayName := strings.TrimSpace(ev.DisplayName)
	if displayName == "" && kind == KindDM {
		displayName = strings.TrimSpace(ev.SenderName)
	}
	if conv == nil {
		convID := uuid.NewV7().String()
		review := openingReview
		parentID := ""
		if parentConv != nil {
			parentID = parentConv.ID
			// 0.3 parity (F47): ONLY newly created child topics inherit initial approval
			// from an already-approved parent group.
			if parentConv.ReviewStatus == ReviewApproved {
				review = ReviewApproved
			}
		}
		following := kind == KindDM || ev.MentionsAgent
		c := Conversation{
			ID:                   convID,
			AgentID:              agentID,
			ChannelID:            channelID,
			ConversationKey:      convKey,
			ProviderTarget:       providerTarget,
			ParentConversationID: parentID,
			Kind:                 kind,
			DisplayName:          displayName,
			TargetHandle:         targetHandle,
			TargetHandleKey:      strings.ToLower(targetHandle),
			ChannelIdentity:      strings.TrimSpace(channelIdentity),
			ReviewStatus:         review,
			Following:            following,
			CreatedAt:            nowMs,
			UpdatedAt:            nowMs,
		}
		c.Target = DisplayTarget(c.Kind, c.ID, c.DisplayName, c.TargetHandle, true)
		if err := s.insertConversationTx(ctx, db, tx, c); err != nil {
			return nil, err
		}
		// Recompute display target after insert in case another DM shares target_handle_key.
		if c.Kind == KindDM && c.TargetHandleKey != "" {
			proj, derr := s.displayTargetQ(ctx, db, tx, c)
			if derr != nil {
				return nil, derr
			}
			if proj != c.Target {
				c.Target = proj
				if _, err := execSQL(ctx, db, tx, `UPDATE conversations SET target = ? WHERE id = ?`, c.Target, c.ID); err != nil {
					return nil, err
				}
			}
		}
		conv = &c
		convCreated = true
	}

	// 4. Update existing conversation state for this genuinely new inbound message.
	convDirty := false
	if !convCreated {
		if rawTarget != "" && conv.ProviderTarget != rawTarget {
			conv.ProviderTarget = rawTarget
			convDirty = true
		} else if conv.ProviderTarget == "" && providerTarget != "" {
			conv.ProviderTarget = providerTarget
			convDirty = true
		}
		if parentConv != nil && conv.ParentConversationID == "" {
			conv.ParentConversationID = parentConv.ID
			convDirty = true
		}
		if strings.TrimSpace(channelIdentity) != "" && conv.ChannelIdentity == "" {
			conv.ChannelIdentity = strings.TrimSpace(channelIdentity)
			convDirty = true
		}
		if displayName != "" && conv.DisplayName != displayName {
			conv.DisplayName = displayName
			convDirty = true
		}
		if kind == KindDM && targetHandle != "" && conv.TargetHandle != targetHandle {
			conv.TargetHandle = targetHandle
			conv.TargetHandleKey = strings.ToLower(targetHandle)
			convDirty = true
		}
		if ev.MentionsAgent && !conv.Following {
			conv.Following = true
			convDirty = true
		}
		// 0.3 parity (F48 / repository/__init__.py:1948-1961): ANY genuinely new inbound
		// message on a denied conversation reopens it to pending review (regardless of Silent).
		if conv.ReviewStatus == ReviewDenied {
			conv.ReviewStatus = ReviewPending
			convDirty = true
		}
		proj, derr := s.displayTargetQ(ctx, db, tx, *conv)
		if derr != nil {
			return nil, derr
		}
		if proj != conv.Target {
			conv.Target = proj
			convDirty = true
		}
	}

	// 5. Resolve inbound reply_to_id and edit_of_id to local host message UUIDs.
	replyToLocal := ""
	if rawReply := strings.TrimSpace(ev.ReplyToID); rawReply != "" {
		replyToLocal, err = s.resolveInboundRefQ(ctx, db, tx, conv.ID, rawReply)
		if err != nil {
			return nil, err
		}
	}
	editOfLocal := ""
	if rawEdit := strings.TrimSpace(ev.EditOfID); rawEdit != "" {
		editOfLocal, err = s.resolveInboundEditRefQ(ctx, db, tx, conv.ID, rawEdit)
		if err != nil {
			return nil, err
		}
	} else if editVersion != "" && providerMsgID != "" {
		// 0.3 parity (F39 / repository/__init__.py:1267-1275): propagate DB lookup error.
		orig, ferr := s.findInboundExactQ(ctx, db, tx, conv.ID, providerMsgID, "")
		if ferr != nil {
			return nil, ferr
		}
		if orig != nil {
			editOfLocal = orig.ID
		}
	}

	// 6. Compute notifies_runtime strictly per 0.3 repository/__init__.py:2087-2095.
	notificationRequested := !ev.Silent
	notifiesRuntime := notificationRequested &&
		conv.ReviewStatus == ReviewApproved &&
		(conv.Kind == KindDM || conv.Following || ev.MentionsAgent)

	meta := make(map[string]any, len(ev.Meta)+3)
	for k, v := range ev.Meta {
		meta[k] = v
	}
	meta["notification_requested"] = notificationRequested
	if _, hasSenderKind := meta["sender_kind"]; !hasSenderKind {
		meta["sender_kind"] = senderType
	}

	seq, err := s.nextSeqTx(ctx, db, tx, conv.ID)
	if err != nil {
		return nil, err
	}
	msgID := uuid.NewV7().String()
	var provIDs []string
	if providerMsgID != "" {
		provIDs = []string{providerMsgID}
	}

	var preparedAtts []Attachment
	if len(ev.Attachments) > 0 {
		preparedAtts = make([]Attachment, 0, len(ev.Attachments))
		var remoteRefs map[string]any
		for idx, a := range ev.Attachments {
			attStatus := strings.ToLower(strings.TrimSpace(a.Status))
			if attStatus == "" || attStatus == "pending" {
				if strings.TrimSpace(a.LocalPath) != "" {
					attStatus = "ready"
				} else if strings.TrimSpace(a.ErrorReason) != "" {
					attStatus = "failed"
				} else {
					attStatus = "downloading"
				}
			}
			attID := strings.TrimSpace(a.AttachmentID)
			rowID := uuid.NewV7().String()
			ord := a.Ordinal
			if ord == 0 && idx > 0 {
				ord = idx
			}
			attKind := strings.TrimSpace(a.Kind)
			if attKind == "" {
				attKind = "file"
			}
			att := Attachment{
				ID:             rowID,
				MessageID:      msgID,
				ConversationID: conv.ID,
				AttachmentID:   attID,
				Ordinal:        ord,
				Filename:       strings.TrimSpace(a.Filename),
				Kind:           attKind,
				ContentType:    strings.TrimSpace(a.ContentType),
				SizeBytes:      a.SizeBytes,
				SHA256:         strings.TrimSpace(a.SHA256),
				LocalPath:      strings.TrimSpace(a.LocalPath),
				Status:         attStatus,
				ErrorReason:    strings.TrimSpace(a.ErrorReason),
				RemoteRef:      a.RemoteRef,
				CreatedAt:      nowMs,
			}
			if att.Filename == "" {
				att.Filename = "attachment.bin"
			}
			if len(a.RemoteRef) > 0 {
				if remoteRefs == nil {
					remoteRefs = make(map[string]any)
				}
				remoteRefs[rowID] = a.RemoteRef
			}
			preparedAtts = append(preparedAtts, att)
		}
		if len(remoteRefs) > 0 {
			meta["attachment_remote_refs"] = remoteRefs
		}
	}

	msg := Message{
		ID:              msgID,
		ConversationID:  conv.ID,
		AgentID:         agentID,
		Seq:             seq,
		Target:          conv.Target,
		ProviderMsgID:   providerMsgID,
		ProviderMsgIDs:  provIDs,
		SenderID:        strings.TrimSpace(ev.SenderID),
		SenderHandle:    strings.TrimSpace(strings.TrimPrefix(ev.SenderHandle, "@")),
		SenderName:      strings.TrimSpace(ev.SenderName),
		SenderType:      senderType,
		Body:            ev.Body,
		ReplyToID:       replyToLocal,
		EditOfID:        editOfLocal,
		EditVersion:     editVersion,
		MentionsAgent:   ev.MentionsAgent,
		NotifiesRuntime: notifiesRuntime,
		IsOutbound:      false,
		DeliveryState:   "",
		ProviderTimeMs:  providerTimePtr,
		ReceivedAtMs:    &receivedAt,
		Metadata:        meta,
		Attachments:     preparedAtts,
		CreatedAt:       msgTime,
	}

	if err := s.insertMessageTx(ctx, db, tx, msg); err != nil {
		return nil, err
	}
	for _, att := range preparedAtts {
		if err := s.insertAttachmentTx(ctx, db, tx, att); err != nil {
			return nil, err
		}
	}

	conv.LatestSeq = seq
	if receivedAt > conv.LastInboundAt {
		conv.LastInboundAt = receivedAt
	}
	conv.UpdatedAt = nowMs
	if convDirty || !convCreated || conv.LatestSeq != 0 {
		if err := s.updateConversationInboundTx(ctx, db, tx, *conv); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("conversation: commit inbound tx: %w", err)
	}

	return &RecordInboundResult{
		Conversation:        *conv,
		Message:             msg,
		ConversationCreated: convCreated,
		MessageCreated:      true,
		NotifiesRuntime:     notifiesRuntime,
		ActivatedCount:      0,
		ShouldReviewReply:   notificationRequested && conv.ReviewStatus != ReviewApproved,
		Deduplicated:        false,
	}, nil
}

// RecordSystemMessage inserts an inbound system message (e.g., fired reminder or handoff)
// with notifies_runtime = 1 into an existing conversation.
func (s *Store) RecordSystemMessage(
	ctx context.Context,
	agentID, convID, body string,
	metadata map[string]any,
) (*Message, error) {
	return s.RecordSystemMessageWithTx(ctx, agentID, convID, body, metadata, nil)
}

// RecordSystemMessageWithTx persists a notifying system message inside a single transaction
// alongside an optional caller-provided beforeCommit callback (e.g. atomic reminder transition).
func (s *Store) RecordSystemMessageWithTx(
	ctx context.Context,
	agentID, convID, body string,
	metadata map[string]any,
	beforeCommit func(db *storage.DB, tx *sql.Tx) error,
) (*Message, error) {
	unlock := s.lockKey("conv:" + convID)
	defer unlock()

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	conv, err := s.getConversationQ(ctx, db, tx, agentID, convID)
	if err != nil {
		return nil, err
	}
	if conv == nil {
		return nil, &CommandError{Code: "SESSION_NOT_FOUND", Message: fmt.Sprintf("unknown thread: %s", convID)}
	}
	if beforeCommit != nil {
		if err := beforeCommit(db, tx); err != nil {
			return nil, err
		}
	}
	seq, err := s.nextSeqTx(ctx, db, tx, conv.ID)
	if err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	meta := make(map[string]any, len(metadata)+1)
	for k, v := range metadata {
		meta[k] = v
	}
	meta["notification_requested"] = true

	msg := Message{
		ID:              uuid.NewV7().String(),
		ConversationID:  conv.ID,
		AgentID:         conv.AgentID,
		Seq:             seq,
		Target:          conv.Target,
		SenderID:        "system",
		SenderHandle:    "system",
		SenderType:      SenderSystem,
		Body:            body,
		NotifiesRuntime: true, // 0.3 parity (R1): system messages always notify runtime
		IsOutbound:      false,
		ReceivedAtMs:    &nowMs,
		Metadata:        meta,
		CreatedAt:       nowMs,
	}
	if err := s.insertMessageTx(ctx, db, tx, msg); err != nil {
		return nil, err
	}
	conv.LatestSeq = seq
	conv.UpdatedAt = nowMs
	// 0.3 parity (R16): system messages advance latest_seq/updated_at without mutating last_inbound_at.
	if _, err := execSQL(ctx, db, tx,
		`UPDATE conversations SET latest_seq = ?, updated_at = ? WHERE id = ?`,
		conv.LatestSeq, conv.UpdatedAt, conv.ID,
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &msg, nil
}

// SetReviewStatus updates a conversation's review status (`pending`, `approved`, `denied`/`rejected`).
// When transitioning PENDING -> APPROVED, activates buffered unread inbound messages whose
// metadata["notification_requested"] is true and matches DM/following/@mention rules
// (mirroring 0.3 CollaborationService.review_contact + activate_pending_inbound, F47:
// approving a parent group does NOT cascade to already-existing pending child topics).
func (s *Store) SetReviewStatus(ctx context.Context, agentID, convID, decision string) (*Conversation, bool, int, error) {
	norm, err := NormalizeReviewStatus(decision)
	if err != nil {
		return nil, false, 0, err
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, false, 0, err
	}

	unlock := s.lockKey("conv:" + convID)
	defer unlock()

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	conv, err := s.getConversationQ(ctx, db, tx, agentID, convID)
	if err != nil {
		return nil, false, 0, err
	}
	if conv == nil {
		return nil, false, 0, &CommandError{Code: "TARGET_NOT_FOUND", Message: fmt.Sprintf("conversation not found: %s", convID)}
	}

	prev := conv.ReviewStatus
	changed := prev != norm
	nowMs := s.nowMs()
	if nowMs > conv.UpdatedAt {
		conv.UpdatedAt = nowMs
	}
	conv.ReviewStatus = norm
	if _, err := execSQL(ctx, db, tx,
		`UPDATE conversations SET review_status = ?, updated_at = ? WHERE id = ?`,
		conv.ReviewStatus, conv.UpdatedAt, conv.ID,
	); err != nil {
		return nil, false, 0, err
	}

	activated := 0
	// 0.3 parity (collaboration/service.py:119): activate pending inbound messages only on
	// PENDING -> APPROVED (not direct DENIED -> APPROVED without a reopening message).
	if prev == ReviewPending && norm == ReviewApproved {
		activated, err = s.activatePendingInboundTx(ctx, db, tx, *conv)
		if err != nil {
			return nil, false, 0, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, false, 0, err
	}
	return conv, changed, activated, nil
}

func (s *Store) activatePendingInboundTx(ctx context.Context, db *storage.DB, tx *sql.Tx, conv Conversation) (int, error) {
	rows, err := querySQL(ctx, db, tx,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 0 AND seq > ?
		 ORDER BY seq ASC`,
		conv.ID, conv.DeliveredSeq,
	)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		m, scanErr := scanMessage(rows)
		if scanErr != nil {
			rows.Close()
			return 0, scanErr
		}
		req, _ := m.Metadata["notification_requested"].(bool)
		if req && (m.SenderType == SenderSystem || conv.Kind == KindDM || conv.Following || m.MentionsAgent) {
			ids = append(ids, m.ID)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	for _, id := range ids {
		if _, err := execSQL(ctx, db, tx,
			`UPDATE messages SET notifies_runtime = 1 WHERE id = ?`,
			id,
		); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}

func (s *Store) insertConversationTx(ctx context.Context, db *storage.DB, tx *sql.Tx, c Conversation) error {
	_, err := execSQL(ctx, db, tx,
		`INSERT INTO conversations (
			id, agent_id, channel_id, target, conversation_key, provider_target, parent_conversation_id,
			kind, display_name, target_handle, target_handle_key, channel_identity,
			review_status, following, delivered_seq, latest_seq, last_inbound_at, last_outbound_at,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.ID, c.AgentID, c.ChannelID, c.Target, c.ConversationKey, c.ProviderTarget, c.ParentConversationID,
		c.Kind, c.DisplayName, c.TargetHandle, c.TargetHandleKey, c.ChannelIdentity,
		c.ReviewStatus, boolToInt(c.Following), c.DeliveredSeq, c.LatestSeq, c.LastInboundAt, c.LastOutboundAt,
		c.CreatedAt, c.UpdatedAt,
	)
	return err
}

// updateConversationInboundTx updates only inbound-owned conversation columns so concurrent
// delivery cursors (delivered_seq) and outbound timestamps are never overwritten.
func (s *Store) updateConversationInboundTx(ctx context.Context, db *storage.DB, tx *sql.Tx, c Conversation) error {
	_, err := execSQL(ctx, db, tx,
		`UPDATE conversations SET
			target = ?, provider_target = ?, parent_conversation_id = ?, display_name = ?,
			target_handle = ?, target_handle_key = ?, channel_identity = ?,
			review_status = ?, following = ?, latest_seq = ?,
			last_inbound_at = ?, updated_at = ?
		 WHERE id = ?`,
		c.Target, c.ProviderTarget, c.ParentConversationID, c.DisplayName,
		c.TargetHandle, c.TargetHandleKey, c.ChannelIdentity,
		c.ReviewStatus, boolToInt(c.Following), c.LatestSeq,
		c.LastInboundAt, c.UpdatedAt,
		c.ID,
	)
	return err
}

func (s *Store) insertMessageTx(ctx context.Context, db *storage.DB, tx *sql.Tx, m Message) error {
	provIDsJSON, err := encodeProviderIDs(m.ProviderMsgIDs)
	if err != nil {
		return err
	}
	metaJSON, err := encodeJSONMap(m.Metadata)
	if err != nil {
		return err
	}
	_, err = execSQL(ctx, db, tx,
		`INSERT INTO messages (
			id, conversation_id, agent_id, seq, target, provider_msg_id, provider_msg_ids_json,
			sender_id, sender_handle, sender_name, sender_type, body, reply_to_id, edit_of_id, edit_version,
			mentions_agent, notifies_runtime, is_outbound, delivery_state, error_message, metadata_json,
			provider_time_ms, received_at_ms, provider_attempted_at_ms, completed_at_ms, provider_receipt_ref, error_kind, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.ConversationID, m.AgentID, m.Seq, m.Target, m.ProviderMsgID, provIDsJSON,
		m.SenderID, m.SenderHandle, m.SenderName, m.SenderType, m.Body, m.ReplyToID, m.EditOfID, m.EditVersion,
		boolToInt(m.MentionsAgent), boolToInt(m.NotifiesRuntime), boolToInt(m.IsOutbound),
		m.DeliveryState, m.ErrorMessage, metaJSON,
		int64PtrToSQL(m.ProviderTimeMs), int64PtrToSQL(m.ReceivedAtMs),
		int64PtrToSQL(m.ProviderAttemptedAtMs), int64PtrToSQL(m.CompletedAtMs),
		m.ProviderReceiptRef, m.ErrorKind, m.CreatedAt,
	)
	return err
}

func (s *Store) insertAttachmentTx(ctx context.Context, db *storage.DB, tx *sql.Tx, a Attachment) error {
	_, err := execSQL(ctx, db, tx,
		`INSERT INTO message_attachments (
			id, message_id, conversation_id, attachment_id, ordinal, filename, kind, content_type,
			size_bytes, sha256, local_path, status, error_reason, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.MessageID, a.ConversationID, a.AttachmentID, a.Ordinal, a.Filename, a.Kind, a.ContentType,
		a.SizeBytes, a.SHA256, a.LocalPath, a.Status, a.ErrorReason, a.CreatedAt,
	)
	return err
}

func (s *Store) findInboundExactQ(ctx context.Context, db *storage.DB, q readQuerier, convID, providerMsgID, editVersion string) (*Message, error) {
	row := queryRowSQL(ctx, db, q,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND provider_msg_id = ? AND edit_version = ?
		 ORDER BY seq ASC LIMIT 1`,
		convID, providerMsgID, editVersion,
	)
	m, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// findMessageByProviderIDQ finds a message in convID matching providerMsgID via either
// provider_msg_id or any chunk ID stored inside provider_msg_ids_json.
func (s *Store) findMessageByProviderIDQ(ctx context.Context, db *storage.DB, q readQuerier, convID, providerMsgID string, outbound bool) (*Message, error) {
	outFlag := boolToInt(outbound)
	row := queryRowSQL(ctx, db, q,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = ? AND provider_msg_id = ?
		 ORDER BY seq ASC LIMIT 1`,
		convID, outFlag, providerMsgID,
	)
	m, err := scanMessage(row)
	if err == nil {
		return &m, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	// Fallback scan for secondary chunk IDs stored in provider_msg_ids_json.
	likePattern := `%"` + escapeLike(providerMsgID) + `"%`
	rows, err := querySQL(ctx, db, q,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = ? AND provider_msg_ids_json LIKE ? ESCAPE '!'
		 ORDER BY seq ASC`,
		convID, outFlag, likePattern,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		cand, scanErr := scanMessage(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if cand.ProviderMsgID == providerMsgID || slices.Contains(cand.ProviderMsgIDs, providerMsgID) {
			return &cand, nil
		}
		var ids []string
		if raw, ok := cand.Metadata["provider_msg_ids"].([]any); ok {
			for _, item := range raw {
				if str, ok := item.(string); ok {
					ids = append(ids, str)
				}
			}
			if slices.Contains(ids, providerMsgID) {
				return &cand, nil
			}
		}
	}
	return nil, rows.Err()
}

func (s *Store) resolveInboundRefQ(ctx context.Context, db *storage.DB, q queryRunner, convID, rawRef string) (string, error) {
	// 1. Direct local message UUID in this conversation?
	var existingID string
	err := queryRowSQL(ctx, db, q,
		`SELECT id FROM messages WHERE conversation_id = ? AND id = ? LIMIT 1`,
		convID, rawRef,
	).Scan(&existingID)
	if err == nil {
		return existingID, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	// 2. Outbound sent/queued message matching provider ID (including multi-chunk IDs).
	if out, err := s.findMessageByProviderIDQ(ctx, db, q, convID, rawRef, true); err != nil {
		return "", err
	} else if out != nil && isHistoryDeliveryState(out.DeliveryState) {
		return out.ID, nil
	}
	// 3. Inbound message matching provider ID.
	if inb, err := s.findMessageByProviderIDQ(ctx, db, q, convID, rawRef, false); err != nil {
		return "", err
	} else if inb != nil {
		return inb.ID, nil
	}
	return "", nil
}

func (s *Store) resolveInboundEditRefQ(ctx context.Context, db *storage.DB, q queryRunner, convID, rawRef string) (string, error) {
	var existingID string
	err := queryRowSQL(ctx, db, q,
		`SELECT id FROM messages WHERE conversation_id = ? AND is_outbound = 0 AND id = ? LIMIT 1`,
		convID, rawRef,
	).Scan(&existingID)
	if err == nil {
		return existingID, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if inb, err := s.findMessageByProviderIDQ(ctx, db, q, convID, rawRef, false); err != nil {
		return "", err
	} else if inb != nil {
		return inb.ID, nil
	}
	return "", nil
}

func normalizeInboundKind(ev channel.InboundEvent) string {
	switch strings.ToLower(strings.TrimSpace(ev.Kind)) {
	case KindDM:
		return KindDM
	case KindThread:
		return KindThread
	case KindGroup:
		return KindGroup
	}
	if strings.HasPrefix(strings.TrimSpace(ev.Target), "dm:") {
		return KindDM
	}
	if strings.TrimSpace(ev.ParentConversationKey) != "" {
		return KindThread
	}
	return KindGroup
}

func normalizeSenderType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case SenderHuman:
		return SenderHuman
	case SenderAgent, "bot":
		return SenderAgent
	case SenderSystem:
		return SenderSystem
	default:
		return SenderUnknown
	}
}

// escapeLike escapes SQL LIKE wildcards using '!' so ESCAPE '!' works identically across
// SQLite, PostgreSQL, and MySQL (including MySQL's default backslash-escape mode).
func escapeLike(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 4)
	for _, r := range s {
		if r == '!' || r == '%' || r == '_' {
			b.WriteByte('!')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// unused json guard
var _ = json.Unmarshal
