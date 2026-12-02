package hostio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"syscall"
)

// Codes .io answers a failed request with, as ("error", message, code), so Lua reads
// e.code instead of parsing messages. The set is fixed; anything unclassified is
// CodeIOFailed.
const (
	// CodeNotFound: a file, directory, executable or handle does not exist.
	CodeNotFound = "not_found"
	// CodePermissionDenied: the operating system refused access.
	CodePermissionDenied = "permission_denied"
	// CodeGrantDenied: the instance's grant refused the exec, read, dial or module.
	CodeGrantDenied = "grant_denied"
	// CodeInvalidArgument: the request itself is malformed.
	CodeInvalidArgument = "invalid_argument"
	// CodeTimeout: the operation's deadline passed.
	CodeTimeout = "timeout"
	// CodeClosed: the handle, pipe or connection was closed, or its owner exited.
	CodeClosed = "closed"
	// CodeChanged: an inspected file changed before it was uploaded.
	CodeChanged = "changed"
	// CodeHTTPStatus: a download answered a non-2xx status; opts carries status.
	CodeHTTPStatus = "http_status"
	// CodeTransport: a network, DNS, TLS or HTTP transport error.
	CodeTransport = "transport"
	// CodeIOFailed: any other failure.
	CodeIOFailed = "io_failed"
)

// codedError carries an explicit code (and optional structured fields) across the
// reply boundary; it satisfies the same ErrorCode/ErrorMessage contract as .db's CodedError.
type codedError struct {
	code string
	opts map[string]any
	err  error
}

func (e *codedError) Error() string        { return e.err.Error() }
func (e *codedError) Unwrap() error        { return e.err }
func (e *codedError) ErrorCode() string    { return e.code }
func (e *codedError) ErrorMessage() string { return e.err.Error() }

// coded marks err with code; nil stays nil.
func coded(code string, err error) error {
	if err == nil {
		return nil
	}
	return &codedError{code: code, err: err}
}

// codef is a new error with code.
func codef(code, format string, args ...any) error {
	return &codedError{code: code, err: fmt.Errorf(format, args...)}
}

// codefOpts is a new error with code and structured option fields.
func codefOpts(code string, opts map[string]any, format string, args ...any) error {
	return &codedError{code: code, opts: opts, err: fmt.Errorf(format, args...)}
}

// transportError classifies an error returned by an HTTP or WebSocket transport call:
// explicit codes (such as grant_denied) and timeouts keep their code, while any other
// network, DNS, TLS or stream failure becomes CodeTransport.
func transportError(err error) error {
	if err == nil {
		return nil
	}
	var ce *codedError
	if errors.As(err, &ce) {
		return err
	}
	if errorCode(err) == CodeTimeout {
		return coded(CodeTimeout, err)
	}
	return coded(CodeTransport, err)
}

// errorDetail returns err's structured code and any optional fields attached to it.
func errorDetail(err error) (string, map[string]any) {
	var ce *codedError
	if errors.As(err, &ce) {
		return ce.code, ce.opts
	}
	return errorCode(err), nil
}

// errorCode classifies err by its chain: an explicit code first, then the standard
// sentinel errors the os, exec, net and context packages wrap.
func errorCode(err error) string {
	var ce *codedError
	if errors.As(err, &ce) {
		return ce.code
	}
	var ne net.Error
	var dns *net.DNSError
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded),
		errors.As(err, &ne) && ne.Timeout():
		return CodeTimeout
	case errors.Is(err, exec.ErrNotFound), errors.Is(err, fs.ErrNotExist),
		errors.As(err, &dns) && dns.IsNotFound:
		return CodeNotFound
	case errors.Is(err, fs.ErrPermission):
		return CodePermissionDenied
	case errors.Is(err, fs.ErrClosed), errors.Is(err, io.ErrClosedPipe), errors.Is(err, net.ErrClosed),
		errors.Is(err, syscall.EPIPE), errors.Is(err, context.Canceled):
		return CodeClosed
	case errors.Is(err, fs.ErrInvalid):
		return CodeInvalidArgument
	}
	return CodeIOFailed
}
