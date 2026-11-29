package channel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// Ported from 0.3 channel_smoke.py:93-126 (I02):
// SendWithRetry stamps a stable AttemptID and per-attempt timeout across retryable failures,
// respects RetryAfterMs, and NEVER retries non-retryable, partial, unknown, or post-part failures.
func TestSendWithRetry03ParityContract(t *testing.T) {
	w := timerwheel.StartNew()
	t.Cleanup(func() { _ = w.Close() })

	t.Run("retries transient error with stable AttemptID and RetryAfterMs", func(t *testing.T) {
		var attempts []string
		var timeoutMs int64
		start := time.Now()
		res, err := channel.SendWithRetry(t.Context(), w, channel.RetryPolicy{
			AttemptTimeout: 5 * time.Second,
			MaxAttempts:    3,
			InitialBackoff: 5 * time.Millisecond,
			MaxBackoff:     20 * time.Millisecond,
		}, channel.SendRequest{
			Target: "dm:u1",
			Body:   "hello",
		}, func(_ context.Context, req channel.SendRequest) (channel.SendResult, error) {
			attempts = append(attempts, req.AttemptID)
			timeoutMs = req.TimeoutMs
			if len(attempts) == 1 {
				return channel.SendResult{Status: "failed", Error: "rate limited"}, &channel.SendFailedError{
					Message:      "rate limited",
					Retryable:    true,
					RetryAfterMs: 30,
				}
			}
			return channel.SendResult{Status: "sent", IDs: []string{"p-1"}}, nil
		})
		if err != nil {
			t.Fatalf("expected retry success, got %v", err)
		}
		if res.Status != "sent" || len(attempts) != 2 {
			t.Fatalf("expected 2 attempts and sent status, got attempts=%d res=%+v", len(attempts), res)
		}
		if attempts[0] == "" || attempts[0] != attempts[1] {
			t.Fatalf("expected stable non-empty AttemptID across retries, got %q vs %q", attempts[0], attempts[1])
		}
		if timeoutMs != 5000 {
			t.Fatalf("expected TimeoutMs=5000, got %d", timeoutMs)
		}
		if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
			t.Fatalf("expected RetryAfterMs >= 30ms backoff, elapsed=%v", elapsed)
		}
	})

	t.Run("never retries non-retryable or partial or unknown failures", func(t *testing.T) {
		cases := []struct {
			name string
			err  error
		}{
			{
				name: "non_retryable",
				err:  &channel.SendFailedError{Message: "bad request", Retryable: false},
			},
			{
				name: "partial",
				err:  &channel.SendOutcomeError{Status: "partial", Message: "chunk 2 failed"},
			},
			{
				name: "unknown",
				err:  &channel.SendOutcomeError{Status: "unknown", Message: "ambiguous timeout"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				_, err := channel.SendWithRetry(t.Context(), w, channel.RetryPolicy{
					AttemptTimeout: time.Second,
					MaxAttempts:    3,
					InitialBackoff: time.Millisecond,
					MaxBackoff:     5 * time.Millisecond,
				}, channel.SendRequest{Target: "dm:u1", Body: "x"}, func(_ context.Context, _ channel.SendRequest) (channel.SendResult, error) {
					calls++
					return channel.SendResult{Status: "failed"}, tc.err
				})
				if err == nil {
					t.Fatal("expected error")
				}
				if calls != 1 {
					t.Fatalf("expected strictly 1 attempt for %s, got %d", tc.name, calls)
				}
			})
		}
	})

	t.Run("never retries once any DeliveredPart reached the peer", func(t *testing.T) {
		calls := 0
		var parts []channel.DeliveredPart
		_, err := channel.SendWithRetry(t.Context(), w, channel.RetryPolicy{
			AttemptTimeout: time.Second,
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
		}, channel.SendRequest{
			Target: "dm:u1",
			Body:   "multi-part",
			OnDelivery: func(p channel.DeliveredPart) error {
				parts = append(parts, p)
				return nil
			},
		}, func(_ context.Context, req channel.SendRequest) (channel.SendResult, error) {
			calls++
			if req.OnDelivery != nil {
				_ = req.OnDelivery(channel.DeliveredPart{
					Index:         0,
					ID:            "prov-1",
					ProviderMsgID: "prov-1",
					Status:        "sent",
					Body:          "part 1",
				})
			}
			return channel.SendResult{Status: "failed"}, &channel.SendFailedError{
				Message:   "transient chunk 2 error",
				Retryable: true,
			}
		})
		if err == nil {
			t.Fatal("expected failure after chunk 1")
		}
		if calls != 1 {
			t.Fatalf("must NOT retry after chunk 1 already reached peer; calls=%d", calls)
		}
		if len(parts) != 1 || parts[0].ID != "prov-1" {
			t.Fatalf("expected OnDelivery to forward chunk 1, got %+v", parts)
		}
	})

	t.Run("never retries unclassified deadline exceeded on non-idempotent send", func(t *testing.T) {
		calls := 0
		_, err := channel.SendWithRetry(t.Context(), w, channel.RetryPolicy{
			AttemptTimeout: 40 * time.Millisecond,
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
		}, channel.SendRequest{Target: "dm:u1", Body: "slow"}, func(aCtx context.Context, _ channel.SendRequest) (channel.SendResult, error) {
			calls++
			<-aCtx.Done()
			return channel.SendResult{Status: "unknown"}, aCtx.Err()
		})
		if err == nil {
			t.Fatal("expected deadline error")
		}
		if calls != 1 {
			t.Fatalf("unclassified timeout on non-idempotent send must NOT retry; calls=%d", calls)
		}
	})

	t.Run("does not retry when parent context is canceled", func(t *testing.T) {
		pctx, cancel := context.WithCancel(t.Context())
		calls := 0
		_, err := channel.SendWithRetry(pctx, w, channel.RetryPolicy{
			AttemptTimeout: time.Second,
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
		}, channel.SendRequest{Target: "dm:u1", Body: "x"}, func(_ context.Context, _ channel.SendRequest) (channel.SendResult, error) {
			calls++
			cancel()
			return channel.SendResult{Status: "failed"}, errors.New("canceled")
		})
		if err == nil || calls != 1 {
			t.Fatalf("expected 1 call and error on canceled parent ctx, got calls=%d err=%v", calls, err)
		}
	})

	t.Run("preserves partial outcome when resumed attempt fails non-retryably", func(t *testing.T) {
		calls := 0
		res, err := channel.SendWithRetry(t.Context(), w, channel.RetryPolicy{
			AttemptTimeout: time.Second,
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
		}, channel.SendRequest{
			Target: "dm:u1",
			Body:   "multi-part",
			OnDelivery: func(_ channel.DeliveredPart) error {
				return nil
			},
		}, func(_ context.Context, req channel.SendRequest) (channel.SendResult, error) {
			calls++
			if calls == 1 {
				if req.ResumeFromIndex != 0 {
					t.Errorf("attempt 1 ResumeFromIndex = %d, want 0", req.ResumeFromIndex)
				}
				_ = req.OnDelivery(channel.DeliveredPart{
					Index:         0,
					ID:            "prov-1",
					ProviderMsgID: "prov-1",
					Status:        "sent",
					Body:          "part 1",
				})
				return channel.SendResult{
					Status:        "partial",
					IDs:           []string{"prov-1"},
					Retryable:     new(true),
					NextPartIndex: 1,
					Error:         "rate limited on part 2",
				}, &channel.SendFailedError{
					Message:       "rate limited on part 2",
					Retryable:     true,
					NextPartIndex: 1,
				}
			}
			if req.ResumeFromIndex != 1 {
				t.Errorf("attempt 2 ResumeFromIndex = %d, want 1", req.ResumeFromIndex)
			}
			// Terminal non-retryable failure on the resumed part.
			return channel.SendResult{
				Status:    "failed",
				Retryable: new(false),
				Error:     "400 bad request on part 2",
			}, &channel.SendFailedError{
				Message:   "400 bad request on part 2",
				Retryable: false,
			}
		})
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
		if res.Status != "partial" {
			t.Fatalf("res.Status = %q, want partial", res.Status)
		}
		if len(res.IDs) != 1 || res.IDs[0] != "prov-1" {
			t.Fatalf("res.IDs = %v, want [prov-1]", res.IDs)
		}
		outcomeErr, ok := errors.AsType[*channel.SendOutcomeError](err)
		if !ok {
			t.Fatalf("expected *channel.SendOutcomeError (SEND_PARTIAL), got %T: %v", err, err)
		}
		if outcomeErr.Code != "SEND_PARTIAL" || outcomeErr.Status != "partial" {
			t.Fatalf("outcomeErr = %+v, want SEND_PARTIAL/partial", outcomeErr)
		}
		if len(outcomeErr.IDs) != 1 || outcomeErr.IDs[0] != "prov-1" {
			t.Fatalf("outcomeErr.IDs = %v, want [prov-1]", outcomeErr.IDs)
		}
	})
}
