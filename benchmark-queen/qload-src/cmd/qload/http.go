package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// qhttp talks to one Queen broker over HTTP/1.1 keep-alive (followers forward to the leader, as goload's clients
// did in the 09-30 grid: process i drives broker i % 3). No retries anywhere: a failed request is counted and, on
// the message path, left to the lease (a lease that runs out redelivers).
//
// With -route namespace (or members) the message path's requests go instead where the broker's routing map puts
// their queue (the Go client's NamespaceRouter: the leader of the queue's namespace's raft group, or one of its
// members); a request the router cannot place, and every request after one failed on a node (for the router's
// suspect time), goes to base as before. Still no retries: the failed request itself is counted as any other.
type qhttp struct {
	base   string
	hc     *http.Client
	router *queen.NamespaceRouter // -route: nil = every request to base

	routed, unrouted atomic.Int64 // message-path requests the router placed, and those it sent to base
}

func newHTTP(base string, conns int, timeout time.Duration, hosts int) *qhttp {
	tr := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        conns * max(1, hosts), // -route: a pool per node it routes to
		MaxIdleConnsPerHost: conns,
		MaxConnsPerHost:     maxConnsPerHost, // -max-conns (0 = no cap): a pool like an SDK's, past it requests wait here
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
		WriteBufferSize:     64 << 10,
		ReadBufferSize:      64 << 10,
	}
	return &qhttp{base: strings.TrimRight(base, "/"), hc: &http.Client{Transport: tr, Timeout: timeout}}
}

// maxConnsPerHost (-max-conns): the most connections this process opens to its broker; 0 = no cap (each request
// that finds none free opens one: under a slow broker a process opened thousands, 12-04 node-5 hit its 20,000).
var maxConnsPerHost int

// tenantHeader, when set (-tenant), goes on every request as x-queen-tenant: the
// tenant this process works as on a broker run with QUEEN_TENANCY_HEADER=1.
var tenantHeader string

// bearerToken, when QLOAD_TOKEN is set, goes on every request as Authorization: a
// Queen Cloud tenant's API key. An environment variable, not a flag, so the key
// never shows up in ps.
var bearerToken = os.Getenv("QLOAD_TOKEN")

type httpErr struct {
	code int
	body string
}

func (e *httpErr) Error() string { return fmt.Sprintf("HTTP %d: %s", e.code, e.body) }

// do issues one request to base; a status outside ok (default 2xx) is an *httpErr carrying the body.
func (q *qhttp) do(ctx context.Context, method, path string, body []byte, ok ...int) (int, []byte, error) {
	code, rb, _, err := q.send(ctx, q.base, method, path, body, ok...)
	return code, rb, err
}

// doRoute is do for a request of the message path, sent where the router puts h (see qhttp). The answer's headers
// tell the router whether its map went stale; a request that got no answer or a 5xx makes its node suspect, and a
// wrong_group refusal makes the router read the map again.
func (q *qhttp) doRoute(ctx context.Context, h queen.RouteHint, method, path string, body []byte, ok ...int) (int, []byte, error) {
	if q.router == nil {
		return q.do(ctx, method, path, body, ok...)
	}
	base, group, placed := q.router.Route(h)
	if !placed {
		q.unrouted.Add(1)
		return q.do(ctx, method, path, body, ok...)
	}
	q.routed.Add(1)
	code, rb, hdr, err := q.send(ctx, base, method, path, body, ok...)
	if hdr != nil {
		q.router.Observe(base, group, hdr)
	}
	switch {
	case err == nil:
	case code == 0 || code >= 500:
		q.router.Failed(base)
	case code == http.StatusBadRequest && bytes.Contains(rb, []byte(`"wrong_group"`)):
		q.router.WrongGroup()
	}
	return code, rb, err
}

// routeStats is the -route summary line ("" without -route).
func (q *qhttp) routeStats() string {
	if q.router == nil {
		return ""
	}
	version := "none"
	if m := q.router.Map(); m != nil {
		version = m.Version
	}
	return fmt.Sprintf("[route] routed=%d to base=%d map reads=%d version=%s", q.routed.Load(), q.unrouted.Load(),
		q.router.Reads(), version)
}

// send issues one request to base; it answers the response's headers when there was a response.
func (q *qhttp) send(ctx context.Context, base, method, path string, body []byte, ok ...int) (int, []byte, http.Header, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, rd)
	if err != nil {
		return 0, nil, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tenantHeader != "" {
		req.Header.Set("x-queen-tenant", tenantHeader)
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := q.hc.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	rb, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return resp.StatusCode, nil, resp.Header, err
	}
	code := resp.StatusCode
	if code >= 200 && code < 300 {
		return code, rb, resp.Header, nil
	}
	for _, c := range ok {
		if c == code {
			return code, rb, resp.Header, nil
		}
	}
	b := string(bytes.TrimSpace(rb))
	if len(b) > 300 {
		b = b[:300] + "..."
	}
	return code, rb, resp.Header, &httpErr{code, b}
}

// ---------------------------------------------------------------------------
// wire shapes (server/src/handlers/raft.rs, the pop/ack/transaction answers)

type qmsg struct {
	ID            string          `json:"id"`
	TransactionID string          `json:"transactionId"`
	PartitionID   string          `json:"partitionId"`
	Partition     string          `json:"partition"`
	LeaseID       string          `json:"leaseId"`
	Data          json.RawMessage `json:"data"`
}

type popResp struct {
	Messages []qmsg `json:"messages"`
}

type popReq struct {
	queue     string
	group     string // "" = queue mode
	subMode   string // subscriptionMode for a new group cursor ("all")
	where     string // a filtered group's where, on every pop of the group
	batch     int
	width     int
	wait      bool
	timeoutMs int
	autoAck   bool
	leaseS    int
}

func (p popReq) path() string {
	var b strings.Builder
	b.WriteString("/api/v1/pop/queue/")
	b.WriteString(p.queue)
	b.WriteString("?batch=")
	b.WriteString(strconv.Itoa(p.batch))
	if p.width > 1 {
		b.WriteString("&partitions=")
		b.WriteString(strconv.Itoa(p.width))
	}
	b.WriteString("&wait=")
	b.WriteString(strconv.FormatBool(p.wait))
	if p.wait {
		b.WriteString("&timeout=")
		b.WriteString(strconv.Itoa(p.timeoutMs))
	}
	b.WriteString("&autoAck=")
	b.WriteString(strconv.FormatBool(p.autoAck))
	if p.leaseS > 0 {
		b.WriteString("&leaseSeconds=")
		b.WriteString(strconv.Itoa(p.leaseS))
	}
	if p.group != "" {
		b.WriteString("&consumerGroup=")
		b.WriteString(p.group)
	}
	if p.subMode != "" {
		b.WriteString("&subscriptionMode=")
		b.WriteString(p.subMode)
	}
	if p.where != "" {
		b.WriteString("&where=")
		b.WriteString(url.QueryEscape(p.where))
	}
	if popFrames {
		b.WriteString("&frames=true")
	}
	return b.String()
}

// popFrames (-pop-frames): ask for the messages as the stored records (the Go client's framed pop answer). A
// broker that does not know the parameter answers JSON, which pop reads as before.
var popFrames bool

// pop returns the messages of one pop (none on 204).
func (q *qhttp) pop(ctx context.Context, p popReq) ([]qmsg, error) {
	code, rb, err := q.doRoute(ctx, queen.RouteHint{Queue: p.queue}, "GET", p.path(), nil)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNoContent || len(rb) == 0 {
		return nil, nil
	}
	if queen.IsPopFrames(rb) {
		f, err := queen.DecodePopFrames(rb)
		if err != nil {
			return nil, fmt.Errorf("pop answer: %v", err)
		}
		ms := make([]qmsg, len(f.Messages))
		pid, pidText := ^uint64(0), ""
		for i := range f.Messages {
			m := &f.Messages[i]
			if m.PartitionID != pid {
				pid, pidText = m.PartitionID, strconv.FormatUint(m.PartitionID, 10)
			}
			ms[i] = qmsg{ID: m.IDString(), TransactionID: m.TransactionID, PartitionID: pidText,
				Partition: m.Partition, LeaseID: f.LeaseID, Data: json.RawMessage(m.Payload)}
		}
		return ms, nil
	}
	var r popResp
	if err := json.Unmarshal(rb, &r); err != nil {
		return nil, fmt.Errorf("pop answer: %v", err)
	}
	return r.Messages, nil
}

// ackBody renders /api/v1/ack/batch for msgs (status completed).
func ackBody(msgs []qmsg, group string) []byte {
	b := make([]byte, 0, 64+len(msgs)*190)
	b = append(b, `{"acknowledgments":[`...)
	for i := range msgs {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendAckOp(b, &msgs[i], false)
	}
	b = append(b, ']')
	if group != "" {
		b = append(b, `,"consumerGroup":"`...)
		b = append(b, group...)
		b = append(b, '"')
	}
	if ackCounts {
		b = append(b, `,"answer":"counts"`...)
	}
	return append(b, '}')
}

// ackCounts (-ack-counts): ask the broker for the totals instead of one object per acked message. A broker that
// does not know the key answers the full list, which ackBatch reads as before.
var ackCounts bool

type ackTotals struct {
	Count   int    `json:"count"`
	Success int    `json:"success"`
	Failed  int    `json:"failed"`
	Error   string `json:"error"`
}

func appendAckOp(b []byte, m *qmsg, typed bool) []byte {
	b = append(b, '{')
	if typed {
		b = append(b, `"type":"ack",`...)
	}
	b = append(b, `"transactionId":"`...)
	b = append(b, m.TransactionID...)
	b = append(b, `","partitionId":"`...)
	b = append(b, m.PartitionID...)
	b = append(b, `","leaseId":"`...)
	b = append(b, m.LeaseID...)
	b = append(b, `","status":"completed"}`...)
	return b
}

type ackItem struct {
	Success bool   `json:"success"`
	Error   string `json:"error"`
}

// ackBatch acks msgs; returns how many the broker settled. Routed by the first message's partition (a pop's
// messages come from one queue; the broker cuts a batch over several groups anyway).
func (q *qhttp) ackBatch(ctx context.Context, msgs []qmsg, group string) (int, error) {
	var h queen.RouteHint
	if len(msgs) > 0 {
		h = queen.RouteHint{PartitionID: msgs[0].PartitionID, LeaseID: msgs[0].LeaseID}
	}
	_, rb, err := q.doRoute(ctx, h, "POST", "/api/v1/ack/batch", ackBody(msgs, group))
	if err != nil {
		return 0, err
	}
	if len(rb) > 0 && rb[0] == '{' {
		var t ackTotals
		if err := json.Unmarshal(rb, &t); err != nil {
			return 0, fmt.Errorf("ack answer: %v", err)
		}
		if t.Count != len(msgs) || t.Success < len(msgs) {
			return t.Success, fmt.Errorf("%d of %d acks refused, first: %s", len(msgs)-t.Success, len(msgs), t.Error)
		}
		return t.Success, nil
	}
	var items []ackItem
	if err := json.Unmarshal(rb, &items); err != nil {
		return 0, fmt.Errorf("ack answer: %v", err)
	}
	ok := 0
	var first string
	for _, it := range items {
		if it.Success {
			ok++
		} else if first == "" {
			first = it.Error
		}
	}
	if ok < len(msgs) {
		return ok, fmt.Errorf("%d of %d acks refused, first: %s", len(msgs)-ok, len(msgs), first)
	}
	return ok, nil
}

type txnResp struct {
	Success *bool  `json:"success"`
	Reason  string `json:"reason"`
	Error   string `json:"error"`
}

type pushItem struct {
	Status string `json:"status"`
	Error  string `json:"error"`
}

func jsonString(b []byte, s string) []byte {
	q, _ := json.Marshal(s)
	return append(b, q...)
}
