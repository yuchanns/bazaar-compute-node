package host

import "context"

type operationActivityKey struct{}

// WithOperationActivity attaches a callback invoked whenever an individual
// host-mediated network operation (e.g., bazaar.http.request, attachments.upload,
// or ws:send) starts or completes. Callers such as channel.SendWithRetry use this
// to grant each upload/message operation its own independent AttemptTimeout budget
// (0.3 ChannelSender per-part timeout parity).
func WithOperationActivity(ctx context.Context, onActivity func()) context.Context {
	if onActivity == nil {
		return ctx
	}
	return context.WithValue(ctx, operationActivityKey{}, onActivity)
}

// TouchOperationActivity signals the enclosing operation-budget tracker, if any,
// that an individual network operation is starting or has completed cleanly.
func TouchOperationActivity(ctx context.Context) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(operationActivityKey{}).(func()); ok && fn != nil {
		fn()
	}
}
