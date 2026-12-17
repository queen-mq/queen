package queen

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// TransactionBuilder provides a fluent API for atomic operations.
//
// Beside the push, link and ack operations, a transaction can carry KV writes and
// timer operations: see KV and Timers below. Those two travel as TOP-LEVEL
// arrays of the request and never inside `operations` -- the reason is in the
// comment on transactionRequest, and it is not a matter of taste.
type TransactionBuilder struct {
	httpClient     *HttpClient
	operations     []Operation
	requiredLeases map[string]bool
	kv             []KVOp
	// Lock handles whose permit this bundle commits under. Kept as handles,
	// not as ops: the token is read when Commit sends, because a lock's own
	// renewal changes it.
	guards []*Lock
	timers []TimerOp
	// err is the first operation a step could not build (a Link of something
	// that names no message): Commit answers it before any request.
	err error
}

// NewTransactionBuilder creates a new TransactionBuilder.
func NewTransactionBuilder(httpClient *HttpClient) *TransactionBuilder {
	return &TransactionBuilder{
		httpClient:     httpClient,
		operations:     make([]Operation, 0),
		requiredLeases: make(map[string]bool),
	}
}

// Ack adds an acknowledgment operation to the transaction.
// messages can be *Message, []*Message, or []Message
// status should be "completed" or "failed"
func (tb *TransactionBuilder) Ack(messages interface{}, status string, opts AckOptions) *TransactionBuilder {
	// Normalize messages to slice
	var msgs []*Message
	switch m := messages.(type) {
	case *Message:
		msgs = []*Message{m}
	case []*Message:
		msgs = m
	case []Message:
		for i := range m {
			msgs = append(msgs, &m[i])
		}
	case Message:
		msgs = []*Message{&m}
	}

	// Add ack operations
	for _, msg := range msgs {
		// Each ack names its own lease. A Queen 2 broker fences an ack with the
		// lease the operation carries, and lends it one from requiredLeases only
		// when the bundle names a single lease: in a bundle spanning two leases,
		// an ack without its own would be applied whoever holds its partition
		// now. 1.x brokers read the operation's lease before requiredLeases too.
		op := Operation{
			Type:          "ack",
			TransactionID: msg.TransactionID,
			PartitionID:   msg.PartitionID,
			LeaseID:       msg.LeaseID,
			Status:        status,
			ConsumerGroup: opts.ConsumerGroup,
		}
		tb.operations = append(tb.operations, op)

		// Track required leases
		if msg.LeaseID != "" {
			tb.requiredLeases[msg.LeaseID] = true
		}
	}

	return tb
}

// Queue returns a TransactionQueueBuilder for adding push and link operations.
func (tb *TransactionBuilder) Queue(name string) *TransactionQueueBuilder {
	return &TransactionQueueBuilder{
		tb:        tb,
		queueName: name,
		partition: DefaultPartition,
	}
}

// KV adds key/value operations to the transaction (PLAN_KV_TIMERS.md §6.3).
//
// This is the point of the whole feature: the write and the gate commit
// together, so an idempotency marker cannot be set by a bundle that then fails,
// and a bundle cannot commit once somebody else has taken the marker. Use
// KVWriteOptions{Required: true} on the op that IS the gate -- without it, a
// lost precondition is only a verdict in the results and the messages still go
// out.
//
// getPrefix is not available here: read work whose cost the caller does not
// bound, inside the transaction holding the outermost lock space (§5.5). It is
// refused before the request leaves.
func (tb *TransactionBuilder) KV(ops ...KVOp) *TransactionBuilder {
	tb.kv = append(tb.kv, ops...)
	return tb
}

// Guard makes this bundle commit only while lock is held.
//
// The guard is a check of the permit's row at the lock's token, Required: the
// broker judges it in the same log entry as the acks, pushes, keys and timers
// beside it. A holder that was paused past its lifetime and replaced commits
// NOTHING -- which the lock by itself cannot promise, since nobody stops an
// expired holder from running.
//
// The token is read when Commit sends, and the lock's own background renewal
// moves it. A guard that lost to that renewal is sent again with the new token;
// one that lost to another holder is the verdict, returned like any lost KV
// precondition (IsKVPrecondition), and the handle then reports the lock lost.
//
// Commit fails with ErrLockNotHeld when the handle holds nothing: a step that
// asked for a guard must not go out without one.
func (tb *TransactionBuilder) Guard(lock *Lock) *TransactionBuilder {
	tb.guards = append(tb.guards, lock)
	return tb
}

// Timers adds timer operations to the transaction: schedule, reschedule and
// cancel, built with ScheduleTimerOp, RescheduleTimerOp and CancelTimerOp.
//
// The canonical uses are the two ends of a saga: schedule the compensation timer
// in the same commit that starts the work, and cancel it in the same commit that
// acks the completion.
func (tb *TransactionBuilder) Timers(ops ...TimerOp) *TransactionBuilder {
	tb.timers = append(tb.timers, ops...)
	return tb
}

// Commit executes the transaction atomically.
//
// WHAT COMES BACK, AND WHEN (§8.3, and the client-go row of §10.2):
//
//   - A lost KV precondition is RETURNED, not raised: err is nil, Success is
//     false and Reason is ReasonKVPrecondition, with FailedIndex, KVReason,
//     Version and Value filled in. It is the expected outcome of every
//     legitimate redelivery -- the redelivery finds the marker already taken --
//     and a caller must be able to branch on it without parsing an error string.
//
//   - Every OTHER failure is an error. A bundle that did not commit must not
//     read as "fine" to a caller who only checks err.
//
// The failing response is still handed back alongside the error, so the reason
// stays readable without unwrapping.
func (tb *TransactionBuilder) Commit(ctx context.Context) (*TransactionResponse, error) {
	if tb.err != nil {
		return nil, tb.err
	}
	if len(tb.operations) == 0 && len(tb.kv) == 0 && len(tb.timers) == 0 && len(tb.guards) == 0 {
		return nil, fmt.Errorf("transaction has no operations")
	}
	if err := validateKVOps(tb.kv); err != nil {
		return nil, err
	}
	for i, op := range tb.kv {
		if op.Op == "getPrefix" {
			return nil, fmt.Errorf("queen: kv operation at index %d: getPrefix is not available inside a transaction; it lives only on POST /api/v1/kv", i)
		}
	}
	if err := validateTimerOps(tb.timers); err != nil {
		return nil, err
	}

	// Build required leases list
	leases := make([]string, 0, len(tb.requiredLeases))
	for lease := range tb.requiredLeases {
		leases = append(leases, lease)
	}

	// Where the kv rider starts in the flat result space: one slot per pushed
	// item and one per ack come first.
	opsFlat := 0
	for _, op := range tb.operations {
		if op.Type == "push" {
			opsFlat += len(op.Items)
		} else {
			opsFlat++
		}
	}

	// A bundle is sent again in ONE case: its guard lost to the lock's own
	// background renewal, which moved the token between the moment the body was
	// built and the moment the broker judged it. The row still names this
	// owner, so the lock is held; nothing committed (a lost required
	// precondition rolls the whole bundle back), so sending it again with the
	// new token is the same step, not a second one.
	for attempt := 0; ; attempt++ {
		// The guards go first in kv: guard i is op i of the rider.
		kv := tb.kv
		if len(tb.guards) > 0 {
			kv = make([]KVOp, 0, len(tb.guards)+len(tb.kv))
			for _, lock := range tb.guards {
				lock.settled()
				guard, err := lock.Guard()
				if err != nil {
					return nil, err
				}
				kv = append(kv, guard)
			}
			kv = append(kv, tb.kv...)
		}
		req := transactionRequest{
			Operations:     tb.operations,
			RequiredLeases: leases,
			KV:             kv,
			Timers:         tb.timers,
		}

		// Make request. The RAW path, not Post: this answer carries a KV
		// `version`, which is a BIGINT, and map[string]interface{} would round
		// it through a float64 (§10.4).
		//
		// With BinaryPush and PushCompression the pushes travel as frames
		// built and compressed here (push_binary.go), and the rest of the
		// bundle as the JSON head in front of them.
		var body []byte
		var err error
		var order []int
		framed := false
		route := transactionRoute(tb.operations, leases, kv, tb.timers)
		if cfg := tb.httpClient.config; cfg.BinaryPush && cfg.PushCompression {
			var raw []byte
			if raw, order, framed = transactionFrames(tb.operations, leases, kv, tb.timers); framed {
				body, err = tb.httpClient.PostRaw(ctx, "/api/v1/transaction", rawRequestBody(raw), route...)
			}
		}
		if !framed {
			body, err = tb.httpClient.PostRaw(ctx, "/api/v1/transaction", req, route...)
		}
		if err != nil {
			// A 4xx from this endpoint still carries the transaction failure
			// shape (a rider refused by the operator's runtime kill switch
			// answers 403 with `reason:"kv_disabled"` or `"timers_disabled"`,
			// deliberately permanent where the standalone route would say 503).
			// Hand it back beside the error so the caller can branch on the
			// reason rather than on prose.
			return failedTransactionFrom(err), fmt.Errorf("transaction commit failed: %w", surfaceError(err))
		}

		response, err := parseTransactionResponse(body)
		if err != nil {
			return nil, err
		}
		restoreResultOrder(response, order)

		logInfo("TransactionBuilder.Commit", map[string]interface{}{
			"operations": len(tb.operations),
			"leases":     len(leases),
			"kv":         len(kv),
			"timers":     len(tb.timers),
			"success":    response.Success,
			"reason":     response.Reason,
		})

		if response.Success {
			return response, nil
		}
		if !response.IsKVPrecondition() {
			return response, fmt.Errorf("transaction failed (%s): %s", response.Reason, response.Error)
		}
		at := response.FailedIndex - opsFlat
		if at < 0 || at >= len(tb.guards) {
			return response, nil
		}
		lock := tb.guards[at]
		var holder struct {
			Owner string `json:"owner"`
		}
		_ = json.Unmarshal(response.Value, &holder)
		ownRenewal := response.KVReason == KVReasonVersion && holder.Owner == lock.Owner()
		if !ownRenewal {
			// Expired, released, or another holder's: the lock is gone.
			lock.markLost("guard")
			return response, nil
		}
		lock.settled()
		if attempt >= 3 || !lock.Held() {
			return response, nil
		}
		// No renew moved the handle's token: one it gave up on (its timeout,
		// a dropped connection) landed all the same, and the handle still has
		// the token that just lost. Renew now: the broker carries a renew with
		// a stale token through for the owner whose row it is, and answers the
		// current token. A refused renew marks the lock lost.
		if sent := kv[at].Expect; sent != nil && *sent == lock.Token() {
			if ok, err := lock.Renew(ctx); err != nil || !ok {
				return response, nil
			}
		}
	}
}

// failedTransactionFrom reads the transaction failure shape out of an HTTP-level
// error body, or returns nil when the body is not one.
func failedTransactionFrom(err error) *TransactionResponse {
	var he *HTTPError
	if !errors.As(err, &he) || he.Body == "" {
		return nil
	}
	resp, perr := parseTransactionResponse([]byte(he.Body))
	if perr != nil {
		return nil
	}
	resp.Success = false
	return resp
}

// parseTransactionResponse decodes a commit answer, including the rider results
// scattered into the flat result space (§8.2 point 1: `[0, ops_flat)` are the
// operations exactly as before, then the kv array, then the timers array).
func parseTransactionResponse(body []byte) (*TransactionResponse, error) {
	var raw struct {
		TransactionID string            `json:"transactionId"`
		Success       *bool             `json:"success"`
		Error         string            `json:"error"`
		Reason        string            `json:"reason"`
		FailedIndex   *int              `json:"failedIndex"`
		KVReason      string            `json:"kvReason"`
		Version       *int64            `json:"version"`
		Value         json.RawMessage   `json:"value"`
		Results       []json.RawMessage `json:"results"`
	}
	if err := decodeKV(body, &raw); err != nil {
		return nil, fmt.Errorf("transaction response: %w", err)
	}

	resp := &TransactionResponse{
		Success:       raw.Success == nil || *raw.Success,
		Error:         raw.Error,
		Reason:        raw.Reason,
		TransactionID: raw.TransactionID,
		KVReason:      raw.KVReason,
		Value:         raw.Value,
		FailedIndex:   -1,
		Results:       raw.Results,
	}
	if raw.Error != "" {
		resp.Success = false
	}
	if raw.FailedIndex != nil {
		resp.FailedIndex = *raw.FailedIndex
	}
	if raw.Version != nil {
		resp.Version = *raw.Version
	}

	// Rider results carry their own `type`, stamped by the broker when it
	// scatters them back into the flat array.
	for _, item := range raw.Results {
		var kind struct {
			Type string `json:"type"`
		}
		if err := decodeKV(item, &kind); err != nil {
			continue
		}
		switch kind.Type {
		case "kv":
			var r KVResult
			if err := decodeKV(item, &r); err == nil {
				resp.KV = append(resp.KV, r)
			}
		case "timer":
			var r TimerResult
			if err := decodeKV(item, &r); err == nil {
				resp.Timers = append(resp.Timers, r)
			}
		}
	}
	return resp, nil
}

// TransactionQueueBuilder provides a fluent API for adding push and link operations to a transaction.
type TransactionQueueBuilder struct {
	tb        *TransactionBuilder
	queueName string
	partition string
}

// Partition sets the partition for push and link operations.
func (tqb *TransactionQueueBuilder) Partition(name string) *TransactionQueueBuilder {
	if name == "" {
		tqb.partition = DefaultPartition
	} else {
		tqb.partition = name
	}
	return tqb
}

// Push adds push operations to the transaction.
// payload can be a single item or a slice.
func (tqb *TransactionQueueBuilder) Push(payload interface{}) *TransactionBuilder {
	// Normalize payload to slice
	var payloads []interface{}
	switch p := payload.(type) {
	case []interface{}:
		payloads = p
	case []map[string]interface{}:
		for _, m := range p {
			payloads = append(payloads, m)
		}
	case []PushItem:
		for _, it := range p {
			payloads = append(payloads, it)
		}
	case []*PushItem:
		for _, it := range p {
			payloads = append(payloads, it)
		}
	default:
		payloads = []interface{}{payload}
	}

	// Build push items.
	//
	// A caller who passes a PushItem controls its own TransactionID, which is
	// what makes a retried transaction idempotent inside the dedup window, and
	// its own Headers. Anything else is treated as a bare payload and gets a
	// minted id, which is the previous behaviour.
	items := make([]PushItem, len(payloads))
	for i, p := range payloads {
		item := PushItem{
			Queue:         tqb.queueName,
			Partition:     tqb.partition,
			Payload:       p,
			TransactionID: GenerateUUID(),
		}
		if v, ok := pushItemOf(p); ok {
			item.Payload = v.Payload
			if v.TransactionID != "" {
				item.TransactionID = v.TransactionID
			}
			item.TraceID = v.TraceID
			if v.Partition != "" {
				item.Partition = v.Partition
			}
			item.Headers = v.Headers
		}
		items[i] = item
	}

	// Add push operation
	op := Operation{
		Type:  "push",
		Items: items,
	}
	tqb.tb.operations = append(tqb.tb.operations, op)

	return tqb.tb
}

// Link adds link operations (a cluster at catalogue version 8): each message
// of messages goes to this queue and partition as the same message -- the
// same id and transactionId -- while its payload stays where it is stored, so
// a hop costs a few bytes whatever the message weighs. It commits with the
// rest of the transaction (the ack of the message, say) or not at all:
//
//	client.Transaction().
//		Ack(msg, "completed", queen.AckOptions{ConsumerGroup: "workers"}).
//		Queue("manual-review").Partition(msg.Partition).
//		Link(msg, queen.LinkOptions{Headers: map[string]string{"review-reason": "amount"}}).
//		Commit(ctx)
//
// messages is what Ack takes (*Message, []*Message, []Message, with their
// Offset and ConsumerGroup as the pop answered them), a FeedEntry or a list of
// them, or LinkSource values. A reader of the target sees the message's
// headers with opts.Headers written over them.
//
// A link into a partition that already holds the message (a retried forward)
// writes nothing and the transaction still commits: its result has "type":
// "link" and "duplicate": true. That is what makes forwarding safe to retry. A
// link rolls the transaction back (Commit returns an error with Success false)
// as source_gone when the source no longer keeps the message, source_mismatch
// when its offset holds another one, and reading_queue when the target is a
// reading queue, which takes only its sources. A list Link cannot read fails
// Commit before any request.
func (tqb *TransactionQueueBuilder) Link(messages interface{}, opts LinkOptions) *TransactionBuilder {
	sources, err := linkSourcesOf(messages)
	if err != nil {
		if tqb.tb.err == nil {
			tqb.tb.err = err
		}
		return tqb.tb
	}
	for _, from := range sources {
		tqb.tb.operations = append(tqb.tb.operations, linkOperation(tqb.queueName, tqb.partition, from, opts.Headers))
	}
	return tqb.tb
}
