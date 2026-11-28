package conversation

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func TestStoreReclaimsKeyLocks(t *testing.T) {
	s := NewStore(nil)
	for i := range 200 {
		unlock := s.lockKey(fmt.Sprintf("conv:%d", i))
		unlock()
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 25 {
				unlock := s.lockKeys([]string{"conv:b", "conv:a"})
				unlock()
			}
		})
	}
	wg.Wait()
	s.locksMu.Lock()
	got := len(s.locks)
	s.locksMu.Unlock()
	if got != 0 {
		t.Fatalf("expected all key locks reclaimed after release, got %d retained", got)
	}
}

func TestCheckOneConversationTxSkipsRevokedReview(t *testing.T) {
	ctx := context.Background()
	db, err := storage.Open(ctx, storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(t.TempDir(), "revoked.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	s := NewStore(db)
	rec, err := s.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9960",
		Kind:            KindDM,
		ProviderMsgID:   "rev-1",
		SenderID:        "9960",
		SenderHandle:    "rev_user",
		Body:            "hello before deny",
	}, ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate concurrent SetReviewStatus(denied) after approvedConvsInReach captured the stale approved snapshot.
	staleApproved := rec.Conversation
	if _, _, _, err := s.SetReviewStatus(ctx, "ag-1", rec.Conversation.ID, ReviewDenied); err != nil {
		t.Fatal(err)
	}

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	msgs, refs, snap, err := s.checkOneConversationTx(ctx, db, tx, staleApproved)
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 || len(refs) != 0 || snap != 0 {
		t.Fatalf("expected revoked conversation to be skipped, got msgs=%d refs=%d snap=%d", len(msgs), len(refs), snap)
	}

	// DeliveredSeq must remain untouched (0) so re-approving later still delivers the message.
	reloaded, err := s.GetConversation(ctx, "ag-1", rec.Conversation.ID)
	if err != nil || reloaded == nil {
		t.Fatalf("reload failed: %v", err)
	}
	if reloaded.DeliveredSeq != 0 {
		t.Fatalf("expected DeliveredSeq=0 on revoked conversation, got %d", reloaded.DeliveredSeq)
	}
}
