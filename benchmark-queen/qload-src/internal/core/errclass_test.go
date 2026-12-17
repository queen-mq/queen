package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
)

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestErrClass(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{errors.New(`HTTP 429: {"error":"overloaded","code":"overloaded"}`), "429 overloaded"},
		{fmt.Errorf("pop q: %w", errors.New(`HTTP 503: {"error":"near its limit","code":"memory_pressure"}`)), "503 memory_pressure"},
		{errors.New(`HTTP 507: {"code": "storage_full"}`), "507 storage_full"},
		{errors.New("HTTP 500: oops"), "500"},
		{context.DeadlineExceeded, "timeout"},
		{fmt.Errorf("Get: %w", net.Error(timeoutErr{})), "timeout"},
		{fmt.Errorf("dial: %w", syscall.ECONNREFUSED), "refused"},
		{fmt.Errorf("read: %w", syscall.ECONNRESET), "reset"},
		{fmt.Errorf("Post: %w", io.EOF), "eof"},
		{errors.New("3 of 10 acks refused, first: lease"), "other"},
	} {
		if got := ErrClass(c.err); got != c.want {
			t.Errorf("ErrClass(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}
