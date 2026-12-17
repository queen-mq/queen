package core

import (
	"context"
	"errors"
	"io"
	"net"
	"regexp"
	"strings"
	"syscall"
)

// BREAK TEST (2026-11-30): what went wrong with one request, so that a broker that refuses (429, 503 with its code,
// 507), one that does not answer in time and one that is gone are counted apart. An HTTP error arrives as text
// ("HTTP 429: {...,\"code\":\"overloaded\"}", cmd/qload's httpErr).
var (
	httpStatusRe = regexp.MustCompile(`HTTP (\d{3}):`)
	errCodeRe    = regexp.MustCompile(`"code":\s*"([a-z0-9_]+)"`)
)

// ErrClass names an error: "429 overloaded", "503 memory_pressure", "507 storage_full", "500" (no code),
// "timeout", "refused", "reset", "eof" or "other".
func ErrClass(err error) string {
	msg := err.Error()
	if m := httpStatusRe.FindStringSubmatch(msg); m != nil {
		if c := errCodeRe.FindStringSubmatch(msg); c != nil {
			return m[1] + " " + c[1]
		}
		return m[1]
	}
	var ne net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNREFUSED), strings.Contains(msg, "connection refused"):
		return "refused"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE), strings.Contains(msg, "connection reset"):
		return "reset"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	}
	return "other"
}
