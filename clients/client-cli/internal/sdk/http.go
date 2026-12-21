package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// GetJSON performs an authenticated GET against path (relative to c.Server,
// optionally carrying a query string) and decodes the JSON response into out.
func (c *Client) GetJSON(ctx context.Context, path string, out any) error {
	_, err := c.DoJSON(ctx, http.MethodGet, path, nil, out)
	return err
}

// PostJSON performs an authenticated POST with an optional JSON request body
// and decodes the JSON response into out.
func (c *Client) PostJSON(ctx context.Context, path string, reqBody, out any) error {
	_, err := c.DoJSON(ctx, http.MethodPost, path, reqBody, out)
	return err
}

// PutJSON performs an authenticated PUT with an optional JSON request body
// and decodes the JSON response into out.
func (c *Client) PutJSON(ctx context.Context, path string, reqBody, out any) error {
	_, err := c.DoJSON(ctx, http.MethodPut, path, reqBody, out)
	return err
}

// DoJSON sends an authenticated JSON HTTP request and returns the HTTP status
// code. Non-2xx responses are returned as *queen.HTTPError so existing proxy
// and broker error classifiers (such as blockedErr) inspect them uniformly.
func (c *Client) DoJSON(ctx context.Context, method, path string, reqBody, out any) (int, error) {
	if c == nil || c.Server == "" {
		return 0, fmt.Errorf("sdk client has no server configured")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	endpoint := strings.TrimRight(c.Server, "/") + path

	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return 0, fmt.Errorf("encode request body: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return 0, fmt.Errorf("build request %s %s: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	if c.Tenant != "" {
		req.Header.Set("x-queen-tenant", c.Tenant)
	}

	hc := c.httpClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, makeHTTPError(resp.StatusCode, resp.Header, raw)
	}

	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

func makeHTTPError(status int, hdr http.Header, raw []byte) *queen.HTTPError {
	he := &queen.HTTPError{
		StatusCode: status,
		Body:       string(raw),
	}
	var env struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(raw, &env) == nil && env.Code != "" {
		he.Code = env.Code
	}
	if ra := strings.TrimSpace(hdr.Get("Retry-After")); ra != "" {
		if secs, err := strconv.ParseFloat(ra, 64); err == nil {
			he.RetryAfterSeconds = &secs
		}
	}
	return he
}
