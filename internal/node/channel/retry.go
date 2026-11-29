package channel

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// RetryPolicy mirrors 0.3 ChannelRetryPolicy (sending.py:28-37):
// per-attempt timeout, up to MaxAttempts retries with capped exponential backoff + full jitter,
// preserving a single stable AttemptID across retries of the same part and NEVER retrying
// partial/unknown outcomes. Zero InitialBackoff/MaxBackoff is explicitly allowed.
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

// SendWithRetry executes sendFn under policy, stamping a stable AttemptID per operation part
// and AttemptTimeout onto each provider attempt (excluding OnDelivery local persistence from
// the provider attempt timer, F29), preserving SEND_UNKNOWN over SEND_PARTIAL (F30), and
// sleeping via wheel between retryable failures.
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
	// 0.3 parity: allow 0 backoff explicitly; only apply defaults when negative.
	if policy.InitialBackoff < 0 {
		policy.InitialBackoff = 250 * time.Millisecond
	}
	if policy.MaxBackoff < 0 {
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
		attemptedAtMs   = time.Now().UTC().UnixMilli()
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
	stampTimes := func(r SendResult) SendResult {
		if r.ProviderAttemptedAtMs <= 0 {
			r.ProviderAttemptedAtMs = attemptedAtMs
		}
		if r.CompletedAtMs <= 0 {
			r.CompletedAtMs = time.Now().UTC().UnixMilli()
		}
		return r
	}
	unknownOutcome := func(err error, res SendResult) (SendResult, error) {
		ids := slices.Clone(allDeliveredIDs)
		msg := ""
		errKind := res.ErrorKind
		receiptRef := res.ProviderReceiptRef
		receipt := res.Receipt
		if oe, ok := errors.AsType[*SendOutcomeError](err); ok {
			clone := *oe
			if len(ids) > 0 {
				clone.IDs = ids
			}
			if clone.Message == "" && err != nil {
				clone.Message = err.Error()
			}
			clone.Status = "unknown"
			if clone.Code == "" {
				clone.Code = "SEND_UNKNOWN"
			}
			return stampTimes(SendResult{
				Status:             "unknown",
				IDs:                ids,
				ProviderReceiptRef: clone.ProviderReceiptRef,
				Error:              clone.Message,
				ErrorKind:          clone.ErrorKind,
				Receipt:            clone.Receipt,
			}), &clone
		}
		if err != nil {
			msg = err.Error()
		}
		return stampTimes(SendResult{
			Status:             "unknown",
			IDs:                ids,
			ProviderReceiptRef: receiptRef,
			Error:              msg,
			ErrorKind:          errKind,
			Receipt:            receipt,
		}), &SendOutcomeError{
			Code:               "SEND_UNKNOWN",
			Status:             "unknown",
			Message:            msg,
			ErrorKind:          errKind,
			NextAction:         "Delivery outcome is unknown. Do not blindly retry the complete send command; confirm whether the message arrived before retrying.",
			IDs:                ids,
			ProviderReceiptRef: receiptRef,
			Receipt:            receipt,
		}
	}
	partialOutcome := func(err error, res SendResult) (SendResult, error) {
		// 0.3 parity (F30 / sending.py:224-229): unknown delivery state ALWAYS takes precedence
		// over partial even when earlier parts already reached the peer!
		if oe, ok := errors.AsType[*SendOutcomeError](err); ok && (oe.Status == "unknown" || oe.Code == "SEND_UNKNOWN") {
			return unknownOutcome(err, res)
		}
		if strings.EqualFold(strings.TrimSpace(res.Status), "unknown") {
			return unknownOutcome(err, res)
		}
		ids := slices.Clone(allDeliveredIDs)
		msg := ""
		errKind := res.ErrorKind
		receiptRef := res.ProviderReceiptRef
		receipt := res.Receipt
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
			return stampTimes(SendResult{
				Status:             "partial",
				IDs:                ids,
				ProviderReceiptRef: clone.ProviderReceiptRef,
				Error:              clone.Message,
				ErrorKind:          clone.ErrorKind,
				Receipt:            clone.Receipt,
			}), &clone
		}
		if fe, ok := errors.AsType[*SendFailedError](err); ok {
			if errKind == "" {
				errKind = fe.ErrorKind
			}
			if receipt == nil {
				receipt = fe.Receipt
			}
		}
		return stampTimes(SendResult{
			Status:             "partial",
			IDs:                ids,
			ProviderReceiptRef: receiptRef,
			Error:              msg,
			ErrorKind:          errKind,
			Receipt:            receipt,
		}), &SendOutcomeError{
			Code:               "SEND_PARTIAL",
			Status:             "partial",
			Message:            msg,
			ErrorKind:          errKind,
			NextAction:         "Delivery was partial. Do not blindly retry the complete send command; inspect delivered parts before sending only missing items.",
			IDs:                ids,
			ProviderReceiptRef: receiptRef,
			Receipt:            receipt,
		}
	}

	for {
		opAttempt++
		if ctx.Err() != nil {
			if everSawPart || len(allDeliveredIDs) > 0 {
				if lastErr != nil {
					return partialOutcome(lastErr, lastRes)
				}
				return partialOutcome(ctx.Err(), lastRes)
			}
			if lastErr != nil {
				return stampTimes(lastRes), lastErr
			}
			return stampTimes(SendResult{Status: "failed", Error: ctx.Err().Error()}), ctx.Err()
		}

		// 0.3 parity (F29 / sending.py:131-135,201-207): each provider sub-operation
		// (upload or visible message part) gets its own AttemptTimeout budget via
		// host.WithOperationActivity, while OnDelivery local DB persistence pauses the
		// provider attempt timer so DB latency never consumes provider attempt budget.
		attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
		var timerMu sync.Mutex
		timerStopped := false
		opTimer := time.AfterFunc(policy.AttemptTimeout, func() {
			cancelAttempt(context.DeadlineExceeded)
		})
		pauseBudget := func() {
			timerMu.Lock()
			if !timerStopped {
				opTimer.Stop()
			}
			timerMu.Unlock()
		}
		resumeFreshBudget := func() {
			timerMu.Lock()
			if !timerStopped {
				opTimer.Reset(policy.AttemptTimeout)
			}
			timerMu.Unlock()
		}
		attemptCtx = host.WithOperationActivity(attemptCtx, resumeFreshBudget)

		attemptReq := req
		attemptReq.ResumeFromIndex = currentPartIdx
		if origCB := req.OnDelivery; origCB != nil {
			attemptReq.OnDelivery = func(part DeliveredPart) error {
				// Pause provider attempt timer while local DB persistence executes (F29).
				pauseBudget()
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
				// Each sequential visible part gets its own fresh AttemptTimeout budget.
				resumeFreshBudget()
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
		res = stampTimes(res)
		lastRes, lastErr = res, err
		if err == nil {
			return res, nil
		}

		retryable, retryAfter, nextPartIdx := classifyRetryableSendError(ctx, err)
		// Per-operation resume (0.3 sending.py:117-187): if a later operation explicitly
		// reports a retryable not_sent failure with NextPartIndex > 0, independently retry
		// ONLY from NextPartIndex with a fresh AttemptID for that new operation.
		if retryable && nextPartIdx > 0 && nextPartIdx >= currentPartIdx {
			if nextPartIdx > currentPartIdx {
				currentPartIdx = nextPartIdx
				req.AttemptID = uuid.NewV7().String()
				opAttempt = 1
				backoff = min(policy.InitialBackoff, policy.MaxBackoff)
			}
			if opAttempt >= policy.MaxAttempts {
				return partialOutcome(err, res)
			}
			delay := max(retryAfter, jitterUpTo(backoff))
			if delay > 0 {
				if sleepErr := sleepRetry(ctx, wheel, delay); sleepErr != nil {
					if everSawPart || len(allDeliveredIDs) > 0 {
						return partialOutcome(lastErr, lastRes)
					}
					return lastRes, lastErr
				}
			}
			backoff = min(policy.MaxBackoff, backoff*2)
			continue
		}

		// Never replay a complete send once any visible part already reached the peer,
		// preserving SEND_UNKNOWN over SEND_PARTIAL (F30).
		if everSawPart || len(allDeliveredIDs) > 0 {
			return partialOutcome(err, res)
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

// partReachedPeer restricts peer-reached classification to accepted delivery states
// (0.3 sending.py:209 parity — failed/unknown parts are NOT treated as accepted).
func partReachedPeer(part DeliveredPart) bool {
	switch strings.ToLower(strings.TrimSpace(part.Status)) {
	case "sent", "confirmed", "queued", "partial":
		return true
	default:
		return false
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
