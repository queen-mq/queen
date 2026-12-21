// Package sdk wires the resolved CLI context to a *queen.Queen client. It
// is a thin adapter so individual commands don't repeat the boilerplate.
package sdk

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	"github.com/smartpricing/queen/clients/client-cli/v2/internal/config"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// Client is a typed handle bundling the *queen.Queen plus its Admin facet and
// an authenticated HTTP client for broker routes not yet wrapped by client-go.
type Client struct {
	Q          *queen.Queen
	A          *queen.Admin
	Server     string
	Context    string
	Token      string
	Tenant     string
	Insecure   bool
	httpClient *http.Client
}

// New builds a client from a resolved CLI context.
func New(r *config.Resolved) (*Client, error) {
	if r == nil {
		return nil, fmt.Errorf("nil resolved context")
	}
	q, err := queen.New(queen.ClientConfig{
		URL:           r.Server,
		BearerToken:   r.Token,
		TimeoutMillis: 30_000,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", r.Server, err)
	}
	hc := &http.Client{Timeout: 30 * time.Second}
	if r.Insecure {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // --insecure
		hc.Transport = tr
	}
	return &Client{
		Q:          q,
		A:          q.Admin(),
		Server:     r.Server,
		Context:    r.Name,
		Token:      r.Token,
		Tenant:     r.Tenant,
		Insecure:   r.Insecure,
		httpClient: hc,
	}, nil
}

// Close flushes buffers and closes the underlying client.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.Q == nil {
		return nil
	}
	return c.Q.Close(ctx)
}
