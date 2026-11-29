package channel

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// RetryPolicy mirrors 0.3 ChannelRetryPolicy (sending.py:28-37):
// per-attempt timeout, up to MaxAttempts retries with capped exponential backoff + full jitter,
// preserving a single stable AttemptID across retries and NEVER retrying partial/unknown outcomes.
type RetryPolicy struct {
	AttemptTimeout time.Duration
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// DefaultRetryPolicy returns the standard 0.3 ChannelRetryPolicy (3 attempts, 250ms..4s, 30s attempt timeout).
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		AttemptTimeout: 30 * time.Second,
		MaxAttempts:    3,
		InitialBackoff: 250 * time.Millisecond,
		MaxBackoff:     4 * time.Second,
	}
}

// LongRetryPolicy returns the 0.3 600s ChannelRetryPolicy used for outbound messages,
// error feedback, and review replies (loop.py:1213, operations.py).
func LongRetryPolicy() RetryPolicy {
	p := DefaultRetryPolicy()
	p.AttemptTimeout = 600 * time.Second
	return p
}

// SendWithRetry executes sendFn under policy, stamping a stable AttemptID and AttemptTimeout
// onto each attempt and sleeping via wheel (or a fallback timer) between retryable failures.
func SendWithRetry(
	ctx context.Context,
	wheel *timerwheel.Wheel,
	policy RetryPolicy,
	req SendRequest,
	sendFn func(ctx context.Context, req SendRequest) (SendResult, error),
) (SendResult, error) {
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 3
	}
	if policy.InitialBackoff <= 0 {
		policy.InitialBackoff = 250 * time.Millisecond
	}
	if policy.MaxBackoff <= 0 {
		policy.MaxBackoff = 4 * time.Second
	}
	if policy.AttemptTimeout <= 0 {
		policy.AttemptTimeout = 30 * time.Second
	}
	if req.AttemptID == "" {
		req.AttemptID = uuid.NewV7().String()
	}
	if req.TimeoutMs <= 0 {
		req.TimeoutMs = policy.AttemptTimeout.Milliseconds()
	}

	backoff := min(policy.InitialBackoff, policy.MaxBackoff)
	var (
		lastRes SendResult
		lastErr error
	)
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if ctx.Err() != nil {
			if lastErr != nil {
				return lastRes, lastErr
			}
			return SendResult{Status: "failed", Error: ctx.Err().Error()}, ctx.Err()
		}

		sawPart := false
		attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
		opTimer := time.AfterFunc(policy.AttemptTimeout, func() {
			cancelAttempt(context.DeadlineExceeded)
		})
		attemptReq := req
		if origCB := req.OnDelivery; origCB != nil {
			attemptReq.OnDelivery = func(part DeliveredPart) error {
				if partReachedPeer(part) {
					sawPart = true
				}
				cbErr := origCB(part)
				if cbErr != nil {
					cancelAttempt(cbErr)
					return cbErr
				}
				// 0.3 parity (sending.py:127-140): each sequential operation/part receives its own
				// AttemptTimeout budget; once part i completes and persists, reset the timer for part i+1.
				opTimer.Reset(policy.AttemptTimeout)
				return nil
			}
		}

		res, err := sendFn(attemptCtx, attemptReq)
		opTimer.Stop()
		cancelAttempt(nil)
		if err != nil && errors.Is(err, context.Canceled) && errors.Is(context.Cause(attemptCtx), context.DeadlineExceeded) {
			err = context.DeadlineExceeded
		}
		lastRes, lastErr = res, err
		if err == nil {
			return res, nil
		}
		// Never retry once any visible part already reached the peer (0.3 sending.py).
		if sawPart {
			return res, err
		}

		retryable, retryAfter := classifyRetryableSendError(ctx, err)
		if !retryable || attempt == policy.MaxAttempts {
			return res, err
		}

		delay := max(retryAfter, jitterUpTo(backoff))
		if delay > 0 {
			if sleepErr := sleepRetry(ctx, wheel, delay); sleepErr != nil {
				return lastRes, lastErr
			}
		}
		backoff = min(policy.MaxBackoff, backoff*2)
	}
	return lastRes, lastErr
}

func partReachedPeer(part DeliveredPart) bool {
	switch part.Status {
	case "", "sent", "queued", "partial":
		if part.ProviderMsgID != "" || len(part.ProviderMsgIDs) > 0 || part.ProviderThreadID != "" {
			return true
		}
		return part.Status == "sent" || part.Status == "queued" || part.Status == "partial"
	default:
		return part.ProviderMsgID != "" || len(part.ProviderMsgIDs) > 0 || part.ProviderThreadID != ""
	}
}

func classifyRetryableSendError(parentCtx context.Context, err error) (bool, time.Duration) {
	if err == nil || parentCtx.Err() != nil {
		return false, 0
	}
	// Never retry partial or unknown delivery outcomes (0.3 sending.py:139-160).
	if _, ok := errors.AsType[*SendOutcomeError](err); ok {
		return false, 0
	}
	// Only retry failures explicitly confirmed retryable (not_sent before reaching the peer,
	// or an idempotent upstream operation). Unclassified transport/timeout errors on
	// non-idempotent sends are uncertain and MUST NOT be retried blindly.
	if failedErr, ok := errors.AsType[*SendFailedError](err); ok {
		if !failedErr.Retryable {
			return false, 0
		}
		return true, time.Duration(max(int64(0), failedErr.RetryAfterMs)) * time.Millisecond
	}
	return false, 0
}

func jitterUpTo(maxDelay time.Duration) time.Duration {
	ms := maxDelay.Milliseconds()
	if ms <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(ms+1))
	if err != nil {
		return maxDelay
	}
	return time.Duration(n.Int64()) * time.Millisecond
}

func sleepRetry(ctx context.Context, wheel *timerwheel.Wheel, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	if wheel != nil {
		if err := wheel.Sleep(ctx, d); err == nil || ctx.Err() != nil {
			return err
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
