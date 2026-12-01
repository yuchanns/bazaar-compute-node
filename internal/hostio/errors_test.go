package hostio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"testing"
)

func TestErrorCode(t *testing.T) {
	_, lookErr := exec.LookPath("bcn-no-such-executable")
	_, openErr := os.Open("/bcn/no/such/file")
	cases := []struct {
		err  error
		want string
	}{
		{codef(CodeGrantDenied, "refused"), CodeGrantDenied},
		{fmt.Errorf("wrapped: %w", coded(CodeChanged, errors.New("x"))), CodeChanged},
		{lookErr, CodeNotFound},
		{openErr, CodeNotFound},
		{&fs.PathError{Op: "open", Path: "x", Err: fs.ErrPermission}, CodePermissionDenied},
		{fmt.Errorf("deadline: %w", context.DeadlineExceeded), CodeTimeout},
		{os.ErrDeadlineExceeded, CodeTimeout},
		{context.Canceled, CodeClosed},
		{io.ErrClosedPipe, CodeClosed},
		{fs.ErrClosed, CodeClosed},
		{errors.New("anything else"), CodeIOFailed},
	}
	for _, c := range cases {
		if got := errorCode(c.err); got != c.want {
			t.Errorf("errorCode(%v) = %q, want %q", c.err, got, c.want)
		}
	}
	if coded(CodeIOFailed, nil) != nil {
		t.Fatal("coded(nil) must stay nil")
	}
	if transportError(nil) != nil {
		t.Fatal("transportError(nil) must stay nil")
	}
	if got := errorCode(transportError(coded(CodeGrantDenied, errors.New("denied")))); got != CodeGrantDenied {
		t.Fatalf("transportError(grant_denied) = %q", got)
	}
	if got := errorCode(transportError(context.DeadlineExceeded)); got != CodeTimeout {
		t.Fatalf("transportError(timeout) = %q", got)
	}
	if got := errorCode(transportError(errors.New("connection refused"))); got != CodeTransport {
		t.Fatalf("transportError(other) = %q", got)
	}
	code, opts := errorDetail(codefOpts(CodeHTTPStatus, map[string]any{"status": int64(404)}, "io: download answered %d", 404))
	if code != CodeHTTPStatus || opts["status"] != int64(404) {
		t.Fatalf("errorDetail = %q %v", code, opts)
	}
}
