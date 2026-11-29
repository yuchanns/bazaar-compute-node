package orchestrator

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
)

func TestMaterializeAttachmentsDeduplicatesConcurrentWorkers(t *testing.T) {
	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("sqlitetest.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	attStore, err := host.NewDiskAttachmentStore(filepath.Join(home, "attachments"))
	if err != nil {
		t.Fatalf("NewDiskAttachmentStore: %v", err)
	}
	meta, err := attStore.PutStream(t.Context(), "photo.png", "image/png", strings.NewReader("concurrent-attachment-payload"), host.DefaultMaxAttachmentBytes)
	if err != nil {
		t.Fatalf("PutStream: %v", err)
	}

	convStore := conversation.NewStore(db)
	agentID := config.NewAgentID()
	rec, err := convStore.RecordInbound(t.Context(), agentID, "ch-1", "bot-1", channel.InboundEvent{
		Type:            "message",
		Target:          "dm:u1",
		ConversationKey: "dm:u1",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "att-race-1",
		SenderID:        "u1",
		SenderHandle:    "u1",
		SenderType:      conversation.SenderHuman,
		Body:            "file attached",
		MentionsAgent:   true,
		Attachments: []channel.InboundAttachment{{
			AttachmentID: meta.ID,
			Filename:     "photo.png",
			ContentType:  "image/png",
			SizeBytes:    meta.Size,
			SHA256:       meta.SHA256,
			Status:       "pending",
		}},
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}

	workspaceDir := filepath.Join(home, "workspaces", agentID)
	o := &Orchestrator{
		convStore: convStore,
		attStore:  attStore,
	}
	ar := &agentRuntime{
		id:           agentID,
		workspaceDir: workspaceDir,
	}

	// Launch 8 concurrent materializeAttachments calls holding the SAME stale pending snapshot
	// (simulating live inbound overlapping reconnect unread recovery).
	const workers = 8
	start := make(chan struct{})
	snapshots := make([]conversation.Message, workers)
	for i := range workers {
		cp := rec.Message
		cp.Attachments = append([]conversation.Attachment(nil), rec.Message.Attachments...)
		snapshots[i] = cp
	}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			o.materializeAttachments(t.Context(), ar, &snapshots[i])
		})
	}
	close(start)
	wg.Wait()

	// Every worker snapshot and the durable DB record must observe status="ready" with valid LocalPath.
	att, ok, err := convStore.GetAttachment(t.Context(), rec.Message.Attachments[0].ID)
	if err != nil || !ok {
		t.Fatalf("GetAttachment: ok=%v err=%v", ok, err)
	}
	if att.Status != "ready" || att.LocalPath == "" || att.ErrorReason != "" {
		t.Fatalf("durable attachment corrupted by concurrent materialization: %+v", att)
	}
	data, err := os.ReadFile(filepath.Join(workspaceDir, filepath.FromSlash(att.LocalPath)))
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", att.LocalPath, err)
	}
	if string(data) != "concurrent-attachment-payload" {
		t.Fatalf("unexpected materialized body: %q", string(data))
	}
	for i, snap := range snapshots {
		if len(snap.Attachments) != 1 || snap.Attachments[0].Status != "ready" || snap.Attachments[0].LocalPath != att.LocalPath {
			t.Fatalf("worker %d snapshot = %+v, want ready/%q", i, snap.Attachments, att.LocalPath)
		}
	}

	// A late caller arriving AFTER attInFlight cleared and opaque source was deleted must ALSO stay ready!
	late := rec.Message
	late.Attachments = append([]conversation.Attachment(nil), rec.Message.Attachments...)
	o.materializeAttachments(t.Context(), ar, &late)

	attAfter, ok, err := convStore.GetAttachment(t.Context(), rec.Message.Attachments[0].ID)
	if err != nil || !ok {
		t.Fatalf("GetAttachment after late caller: ok=%v err=%v", ok, err)
	}
	if attAfter.Status != "ready" || attAfter.LocalPath == "" {
		t.Fatalf("late stale caller overwrote ready attachment: %+v", attAfter)
	}
	if late.Attachments[0].Status != "ready" || late.Attachments[0].LocalPath != attAfter.LocalPath {
		t.Fatalf("late caller snapshot = %+v, want ready/%q", late.Attachments[0], attAfter.LocalPath)
	}
}
