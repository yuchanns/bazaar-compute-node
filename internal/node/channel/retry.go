package channel

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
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
		lastRes         SendResult
		lastErr         error
		allDeliveredIDs []string
		seenIDs         = make(map[string]struct{})
		everSawPart     = false
		currentPartIdx  = req.ResumeFromIndex
		opAttempt       = 0
	)
	recordIDs := func(ids []string) {
		for _, id := range ids {
			if id == "" {
				continue
			}
			if _, ok := seenIDs[id]; !ok {
				seenIDs[id] = struct{}{}
				allDeliveredIDs = append(allDeliveredIDs, id)
			}
		}
	}
	partialOutcome := func(err error) (SendResult, error) {
		ids := slices.Clone(allDeliveredIDs)
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		if oe, ok := errors.AsType[*SendOutcomeError](err); ok && oe.Status == "partial" {
			clone := *oe
			if len(ids) > 0 {
				clone.IDs = ids
			}
			if clone.Message == "" {
				clone.Message = msg
			}
			return SendResult{Status: "partial", IDs: ids, Error: clone.Message}, &clone
		}
		return SendResult{
			Status: "partial",
			IDs:    ids,
			Error:  msg,
		}, &SendOutcomeError{
			Code:       "SEND_PARTIAL",
			Status:     "partial",
			Message:    msg,
			NextAction: "Delivery was partial. Do not blindly retry the complete send command; inspect delivered parts before sending only missing items.",
			IDs:        ids,
		}
	}

	for {
		opAttempt++
		if ctx.Err() != nil {
			if everSawPart || len(allDeliveredIDs) > 0 {
				if lastErr != nil {
					return partialOutcome(lastErr)
				}
				return partialOutcome(ctx.Err())
			}
			if lastErr != nil {
				return lastRes, lastErr
			}
			return SendResult{Status: "failed", Error: ctx.Err().Error()}, ctx.Err()
		}

		attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
		var timerMu sync.Mutex
		timerStopped := false
		opTimer := time.AfterFunc(policy.AttemptTimeout, func() {
			cancelAttempt(context.DeadlineExceeded)
		})
		resetBudget := func() {
			timerMu.Lock()
			if !timerStopped {
				opTimer.Reset(policy.AttemptTimeout)
			}
			timerMu.Unlock()
		}
		attemptCtx = host.WithOperationActivity(attemptCtx, resetBudget)

		attemptReq := req
		attemptReq.ResumeFromIndex = currentPartIdx
		if origCB := req.OnDelivery; origCB != nil {
			attemptReq.OnDelivery = func(part DeliveredPart) error {
				if partReachedPeer(part) {
					everSawPart = true
				}
				if part.ProviderMsgID != "" {
					recordIDs([]string{part.ProviderMsgID})
				}
				recordIDs(part.ProviderMsgIDs)
				cbErr := origCB(part)
				if cbErr != nil {
					cancelAttempt(cbErr)
					return cbErr
				}
				// 0.3 parity (sending.py:127-140): each sequential operation/part receives its own
				// AttemptTimeout budget; once part i completes and persists, reset the timer for part i+1.
				resetBudget()
				return nil
			}
		}

		res, err := sendFn(attemptCtx, attemptReq)
		timerMu.Lock()
		timerStopped = true
		opTimer.Stop()
		timerMu.Unlock()
		cancelAttempt(nil)
		if err != nil && errors.Is(err, context.Canceled) && errors.Is(context.Cause(attemptCtx), context.DeadlineExceeded) {
			err = context.DeadlineExceeded
		}
		recordIDs(res.IDs)
		if len(allDeliveredIDs) > 0 {
			res.IDs = slices.Clone(allDeliveredIDs)
		}
		lastRes, lastErr = res, err
		if err == nil {
			return res, nil
		}

		retryable, retryAfter, nextPartIdx := classifyRetryableSendError(ctx, err)
		// Per-operation resume (0.3 sending.py:117-187): if a later operation explicitly
		// reports a retryable not_sent failure with NextPartIndex > 0, independently retry
		// ONLY from NextPartIndex without replaying already-delivered parts.
		if retryable && nextPartIdx > 0 && nextPartIdx >= currentPartIdx {
			if nextPartIdx > currentPartIdx {
				currentPartIdx = nextPartIdx
				opAttempt = 1
				backoff = min(policy.InitialBackoff, policy.MaxBackoff)
			}
			if opAttempt >= policy.MaxAttempts {
				return partialOutcome(err)
			}
			delay := max(retryAfter, jitterUpTo(backoff))
			if delay > 0 {
				if sleepErr := sleepRetry(ctx, wheel, delay); sleepErr != nil {
					if everSawPart || len(allDeliveredIDs) > 0 {
						return partialOutcome(lastErr)
					}
					return lastRes, lastErr
				}
			}
			backoff = min(policy.MaxBackoff, backoff*2)
			continue
		}

		// Never replay a complete send once any visible part already reached the peer,
		// and preserve an aggregate partial outcome even if a resumed attempt returned
		// a terminal non-retryable "failed" status.
		if everSawPart || len(allDeliveredIDs) > 0 {
			return partialOutcome(err)
		}

		if !retryable || opAttempt >= policy.MaxAttempts {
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

func classifyRetryableSendError(parentCtx context.Context, err error) (bool, time.Duration, int) {
	if err == nil || parentCtx.Err() != nil {
		return false, 0, 0
	}
	// Never retry partial or unknown delivery outcomes (0.3 sending.py:139-160).
	if _, ok := errors.AsType[*SendOutcomeError](err); ok {
		return false, 0, 0
	}
	// Only retry failures explicitly confirmed retryable (not_sent before reaching the peer,
	// or an idempotent upstream operation). Unclassified transport/timeout errors on
	// non-idempotent sends are uncertain and MUST NOT be retried blindly.
	if failedErr, ok := errors.AsType[*SendFailedError](err); ok {
		if !failedErr.Retryable {
			return false, 0, 0
		}
		return true, time.Duration(max(int64(0), failedErr.RetryAfterMs)) * time.Millisecond, failedErr.NextPartIndex
	}
	return false, 0, 0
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
