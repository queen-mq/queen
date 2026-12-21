package queen

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
)

// Admin provides administrative API methods.
type Admin struct {
	httpClient *HttpClient
}

// NewAdmin creates a new Admin client.
func NewAdmin(httpClient *HttpClient) *Admin {
	return &Admin{httpClient: httpClient}
}

// === Resources ===

// GetOverview returns the system overview.
func (a *Admin) GetOverview(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/api/v1/resources/overview", 0, "")
}

// GetNamespaces returns all namespaces.
func (a *Admin) GetNamespaces(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/api/v1/resources/namespaces", 0, "")
}

// === Namespaces in raft groups (PLAN_NAMESPACES.md) ===

// PlaceNamespace places namespace ns in raft group group
// (PUT /api/v1/namespaces/<ns>, {"group": g}): a namespace group of the
// cluster, or the tenant's default group. A placement is written once:
// another group is refused (409 namespace_conflict), and so is a namespace
// the default group already holds data of (409 namespace_has_data) — which,
// on brokers of 2026-12-17, includes placing it again in the same group once
// a queue is configured into it: read it first (GetNamespace) when the call
// may repeat. A queue is in the namespace only once its configure names it:
// Queue(q).Namespace(ns).Create().
func (a *Admin) PlaceNamespace(ctx context.Context, ns string, group int) (map[string]interface{}, error) {
	path := "/api/v1/namespaces/" + url.PathEscape(ns)
	raw, err := a.httpClient.PutRaw(ctx, path, map[string]interface{}{"group": group})
	if err != nil {
		return nil, err
	}
	return parseBody(raw)
}

// GetNamespace reads one namespace's group (GET /api/v1/namespaces/<ns>):
// `declared` false for a namespace nobody placed, which lives in the
// tenant's default group.
func (a *Admin) GetNamespace(ctx context.Context, ns string) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/api/v1/namespaces/"+url.PathEscape(ns), 0, "")
}

// Routes reads the broker's routing map (GET /api/v1/namespaces): every
// placed namespace and its group, every queue configured into a namespace of
// another group, the tenant's default group, each group's nodes and leader,
// and a version of all of it. An error from a broker without the routing
// call (one raft group, or older than the call).
func (a *Admin) Routes(ctx context.Context) (*RouteMap, error) {
	raw, err := a.httpClient.GetRaw(ctx, RoutesPath)
	if err != nil {
		return nil, err
	}
	return ParseRouteMap(raw)
}

// SetNamespaceAliases attaches existing KV namespaces and lock names to Queen
// namespace ns (PUT /api/v1/namespaces/<ns>/aliases) so moves carry them with
// ns. Refused (409 alias_elsewhere) if any named KV namespace holds data in
// another sub-cluster than ns's.
func (a *Admin) SetNamespaceAliases(ctx context.Context, ns string, kv, locks []string) (map[string]interface{}, error) {
	if kv == nil {
		kv = []string{}
	}
	if locks == nil {
		locks = []string{}
	}
	path := "/api/v1/namespaces/" + url.PathEscape(ns) + "/aliases"
	raw, err := a.httpClient.PutRaw(ctx, path, map[string]interface{}{"kv": kv, "locks": locks})
	if err != nil {
		return nil, err
	}
	return parseBody(raw)
}

// GetTasks returns all tasks.
func (a *Admin) GetTasks(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/api/v1/resources/tasks", 0, "")
}

// ListQueuesParams contains parameters for listing queues.
type ListQueuesParams struct {
	Namespace string
	Task      string
	Limit     int
	Offset    int
}

// ListQueues returns queues matching the parameters.
func (a *Admin) ListQueues(ctx context.Context, params ListQueuesParams) (map[string]interface{}, error) {
	query := url.Values{}
	if params.Namespace != "" {
		query.Set("namespace", params.Namespace)
	}
	if params.Task != "" {
		query.Set("task", params.Task)
	}
	if params.Limit > 0 {
		query.Set("limit", strconv.Itoa(params.Limit))
	}
	if params.Offset > 0 {
		query.Set("offset", strconv.Itoa(params.Offset))
	}

	path := "/api/v1/resources/queues"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetQueue returns details for a specific queue.
func (a *Admin) GetQueue(ctx context.Context, name string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/resources/queues/%s", url.PathEscape(name))
	return a.httpClient.Get(ctx, path, 0, "")
}

// GetQueueDepth returns the per-partition backlog of a queue — the cheap
// sibling of GetQueue: watermark arithmetic only, no segments, no timestamps.
// Shape: {queue, group, pending, partitionsPending, conflation,
// effectivePending, partitions: [{partition, pending}]}.
// An empty group means queue-level pending under the same worst-cursor
// precedence the dashboard publishes; a named group is that group's own
// backlog per partition (a group with no cursor on a partition owes its whole
// retained range). Requires broker >= 1.0.4: an older broker answers 404
// no_such_route, so a caller that must run against both falls back to
// GetQueue on that error.
//
// The last three fields arrive from broker >= 1.1.0 and exist because
// conflation makes "pending" two different numbers (PLAN_CONFLATION.md §5.3):
//
//	pending           LOG depth: positions still to retire.
//	partitionsPending how many partitions hold at least one pending message.
//	conflation        whether this GROUP is registered for last-value delivery.
//	effectivePending  WORK depth: handler invocations remaining. Equals
//	                  partitionsPending for a conflating group (one invocation
//	                  per non-empty partition) and pending for every other group.
//
// Read them together or the alert is wrong in both directions: a conflating
// queue sitting at pending 4,000,000 / effectivePending 12 is healthy, and the
// same two numbers on a non-conflating group are an incident. An older broker
// omits all three, so read them with the two-value form and treat absence as
// "not conflating".
func (a *Admin) GetQueueDepth(ctx context.Context, name string, group string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/resources/queues/%s/depth", url.PathEscape(name))
	if group != "" {
		path += "?group=" + url.QueryEscape(group)
	}
	return a.httpClient.Get(ctx, path, 0, "")
}

// ClearQueue clears all messages from a queue (or one partition).
//
// NOTE: there is no server-side endpoint for this operation today. The
// closest the broker offers is a full DELETE /api/v1/resources/queues/:queue
// which drops the queue together with its messages and partition records.
//
// This method is preserved as a stub so existing callers keep compiling, but
// it always returns an error. To clear a queue, drop and recreate it via
// Queue(name).Delete() + Queue(name).Config(...).Create() or use the
// dashboard's drop flow.
func (a *Admin) ClearQueue(ctx context.Context, name string, partition string) (map[string]interface{}, error) {
	return nil, fmt.Errorf("ClearQueue is not implemented server-side; drop and recreate the queue, or delete messages individually via DeleteMessage")
}

// GetPartitions returns the partitions of a queue.
//
// There is no dedicated /api/v1/resources/partitions endpoint on the
// server. Partition data is bundled into the queue-detail view, so this
// method calls GET /api/v1/status/queues/:queue?includePartitions=true and
// returns the full {queue, partitions, totals} payload.
//
// queueName is required.
func (a *Admin) GetPartitions(ctx context.Context, queueName string) (map[string]interface{}, error) {
	if queueName == "" {
		return nil, fmt.Errorf("queue name is required")
	}
	path := fmt.Sprintf("/api/v1/status/queues/%s?includePartitions=true",
		url.PathEscape(queueName))
	return a.httpClient.Get(ctx, path, 0, "")
}

// === Messages ===

// ListMessagesParams contains parameters for listing messages.
type ListMessagesParams struct {
	Queue         string
	Partition     string
	Status        string
	ConsumerGroup string
	Limit         int
	Offset        int
}

// ListMessages returns messages matching the parameters.
func (a *Admin) ListMessages(ctx context.Context, params ListMessagesParams) (map[string]interface{}, error) {
	query := url.Values{}
	if params.Queue != "" {
		query.Set("queue", params.Queue)
	}
	if params.Partition != "" {
		query.Set("partition", params.Partition)
	}
	if params.Status != "" {
		query.Set("status", params.Status)
	}
	if params.ConsumerGroup != "" {
		query.Set("consumerGroup", params.ConsumerGroup)
	}
	if params.Limit > 0 {
		query.Set("limit", strconv.Itoa(params.Limit))
	}
	if params.Offset > 0 {
		query.Set("offset", strconv.Itoa(params.Offset))
	}

	path := "/api/v1/messages"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetMessage returns a specific message.
func (a *Admin) GetMessage(ctx context.Context, partitionID, transactionID string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/messages/%s/%s",
		url.PathEscape(partitionID), url.PathEscape(transactionID))
	return a.httpClient.Get(ctx, path, 0, "")
}

// DeleteMessage deletes a specific message.
func (a *Admin) DeleteMessage(ctx context.Context, partitionID, transactionID string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/messages/%s/%s",
		url.PathEscape(partitionID), url.PathEscape(transactionID))
	return a.httpClient.Delete(ctx, path)
}

// RetryMessage replays a DEAD-LETTERED message: the broker MOVES the newest
// dead-letter record at this address back into the log -- push the frame and
// delete the record in one broker command. Only dead-lettered addresses can be
// replayed; a live message 404s.
//
// IDEMPOTENT BY ROW, which is what changed with the move primitive (broker
// 1.6.0; the four defects this used to warn about were all in the two-statement
// implementation it replaced):
//
//  1. The replayed frame carries a DETERMINISTIC transaction id, `dlq:<row
//     id>`, so a second call cannot mint a second copy. In practice it does not
//     get that far: the row was deleted in the same transaction as the push, so
//     the second call answers 404.
//  2. Two concurrent callers are serialised by the broker's log, and the
//     loser's push carries the same transaction id -- never a second copy.
//  3. There is no "replayed but still dead-lettered" state to report: the push
//     and the delete commit together or not at all. An error carrying
//     "dlqRowRemoved":false means the broker refused and nothing happened; one
//     whose "dlqRowRemoved" is null means the broker never learned the
//     outcome, and the answer is to re-read the DLQ, not to resend blindly.
//  4. Only the addressed consumer group's record is removed. An address can
//     carry one row per group; this replays the most recent one and leaves the
//     others exactly where they were.
//
// Answers 200 {success, result:"moved"|"duplicate", queue, partition,
// consumerGroup, dlqId, originalTransactionId, replayedAs{...}, dlqRowRemoved}.
// "duplicate" means nothing was written AND nothing was removed: something in
// the destination's dedup window already carries that transaction id, and the
// broker will not destroy a record it did not replay.
//
// Still sent with WithoutFailoverRetry: it is a write, and a blind resend by
// the transport would hide a verdict the caller has to read. The replayed copy
// lands at the partition TAIL with a new message id, so it is out of order with
// respect to its own key, and its age clock restarts at the destination.
func (a *Admin) RetryMessage(ctx context.Context, partitionID, transactionID string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/messages/%s/%s/retry",
		url.PathEscape(partitionID), url.PathEscape(transactionID))
	return a.httpClient.Post(ctx, path, map[string]interface{}{}, WithoutFailoverRetry())
}

// MoveMessageToDLQ moves a message to the dead letter queue.
//
// NOTE: genuinely not implemented server-side -- unlike RetryMessage above,
// which the broker has. server/src/main.rs registers exactly three routes under
// this prefix (GET and DELETE on the address, plus POST .../retry) and no
// force-move among them. The broker moves messages to the DLQ on its own when
// retryLimit is exceeded; the stub is kept so callers get this sentence instead
// of a bare 404.
func (a *Admin) MoveMessageToDLQ(ctx context.Context, partitionID, transactionID string) (map[string]interface{}, error) {
	return nil, fmt.Errorf("MoveMessageToDLQ is not implemented server-side; ack with --failed to drive a message into the DLQ via the retry-limit path")
}

// === Traces ===

// GetTracesByName returns traces by name.
func (a *Admin) GetTracesByName(ctx context.Context, traceName string, limit, offset int) (map[string]interface{}, error) {
	query := url.Values{}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		query.Set("offset", strconv.Itoa(offset))
	}

	path := fmt.Sprintf("/api/v1/traces/by-name/%s", url.PathEscape(traceName))
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetTraceNames returns all trace names.
func (a *Admin) GetTraceNames(ctx context.Context, limit, offset int) (map[string]interface{}, error) {
	query := url.Values{}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		query.Set("offset", strconv.Itoa(offset))
	}

	path := "/api/v1/traces/names"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetTracesForMessage returns traces for a specific message.
func (a *Admin) GetTracesForMessage(ctx context.Context, partitionID, transactionID string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/traces/%s/%s",
		url.PathEscape(partitionID), url.PathEscape(transactionID))
	return a.httpClient.Get(ctx, path, 0, "")
}

// === Analytics/Status ===

// GetStatusParams contains parameters for status queries.
type GetStatusParams struct {
	Queue     string
	Namespace string
	Task      string
}

// GetStatus returns the system status.
func (a *Admin) GetStatus(ctx context.Context, params GetStatusParams) (map[string]interface{}, error) {
	query := url.Values{}
	if params.Queue != "" {
		query.Set("queue", params.Queue)
	}
	if params.Namespace != "" {
		query.Set("namespace", params.Namespace)
	}
	if params.Task != "" {
		query.Set("task", params.Task)
	}

	path := "/api/v1/status"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetQueueStats returns queue statistics.
func (a *Admin) GetQueueStats(ctx context.Context, namespace, task string) (map[string]interface{}, error) {
	query := url.Values{}
	if namespace != "" {
		query.Set("namespace", namespace)
	}
	if task != "" {
		query.Set("task", task)
	}

	path := "/api/v1/status/queues"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetQueueDetail returns detailed statistics for a queue.
func (a *Admin) GetQueueDetail(ctx context.Context, name string, includePartitions bool) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/status/queues/%s", url.PathEscape(name))
	if includePartitions {
		path += "?includePartitions=true"
	}
	return a.httpClient.Get(ctx, path, 0, "")
}

// GetAnalytics returns analytics data.
func (a *Admin) GetAnalytics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	query := url.Values{}
	if from != "" {
		query.Set("from", from)
	}
	if to != "" {
		query.Set("to", to)
	}

	path := "/api/v1/status/analytics"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// === Consumer Groups ===

// ListConsumerGroups returns all consumer groups.
func (a *Admin) ListConsumerGroups(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/api/v1/consumer-groups", 0, "")
}

// RefreshConsumerStats refreshes consumer group statistics.
func (a *Admin) RefreshConsumerStats(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Post(ctx, "/api/v1/stats/refresh", nil)
}

// GetConsumerGroup returns details for a specific consumer group.
func (a *Admin) GetConsumerGroup(ctx context.Context, name string) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/consumer-groups/%s", url.PathEscape(name))
	return a.httpClient.Get(ctx, path, 0, "")
}

// GetLaggingConsumers returns consumer groups with lag above the threshold.
func (a *Admin) GetLaggingConsumers(ctx context.Context, minLagSeconds int) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/consumer-groups/lagging?minLagSeconds=%d", minLagSeconds)
	return a.httpClient.Get(ctx, path, 0, "")
}

// SetConsumerGroupWhere changes the where of a filtered consumer group on
// queueName (a cluster at catalogue version 8): the conditions QueueBuilder.Where
// or WhereExpr fixed at the group's first pop. where is the one-string form
// ("data.kind = 'order.paid'") or conditions (a FeedCondition, a list of them,
// [field, op, value] lists). It applies from the next push; the messages the
// group already has stay. The broker answers 404 when the group does not
// filter that queue (a group that never popped it with a where).
//
// Wire shape (POST /api/v1/consumer-groups/:group/subscription):
//
//	{ "queue": "orders", "where": "data.kind = 'order.paid'" }
//
// A filtered group is deleted as any group, with DeleteConsumerGroupForQueue.
func (a *Admin) SetConsumerGroupWhere(ctx context.Context, consumerGroup, queueName string, where interface{}) (map[string]interface{}, error) {
	if consumerGroup == "" || queueName == "" {
		return nil, fmt.Errorf("a group's where needs the group and the queue it filters")
	}
	w, err := whereValue(where)
	if err != nil {
		return nil, err
	}
	if w == nil {
		return nil, fmt.Errorf("a group's where needs at least one condition (to read the queue unfiltered, start a new group)")
	}
	path := fmt.Sprintf("/api/v1/consumer-groups/%s/subscription", url.PathEscape(consumerGroup))
	return a.httpClient.Post(ctx, path, map[string]interface{}{"queue": queueName, "where": w})
}

// DeleteConsumerGroupForQueue deletes a consumer group for a specific queue.
func (a *Admin) DeleteConsumerGroupForQueue(ctx context.Context, consumerGroup, queueName string, deleteMetadata bool) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/consumer-groups/%s/queues/%s?deleteMetadata=%t",
		url.PathEscape(consumerGroup), url.PathEscape(queueName), deleteMetadata)
	return a.httpClient.Delete(ctx, path)
}

// SeekConsumerGroupOptions contains options for seeking a consumer group.
//
// The server accepts EXACTLY ONE of:
//   - ToEnd: true  -- seek the cursor past every existing message
//   - Timestamp: a non-empty RFC3339 string  -- seek to that point in time
//
// "Seek to beginning" is expressed by passing a very early timestamp such
// as "1970-01-01T00:00:00Z".
type SeekConsumerGroupOptions struct {
	// Timestamp is an RFC3339 string. Mutually exclusive with ToEnd.
	Timestamp string
	// ToEnd jumps the cursor past the latest message. Mutually exclusive
	// with Timestamp.
	ToEnd bool
}

// SeekConsumerGroup seeks a consumer group to a specific position.
//
// Wire shape (POST /api/v1/consumer-groups/:cg/queues/:queue/seek):
//
//	{ "toEnd": true }            // jump past the latest message
//	{ "timestamp": "2026-…" }    // jump to a specific time
func (a *Admin) SeekConsumerGroup(ctx context.Context, consumerGroup, queueName string, opts SeekConsumerGroupOptions) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/consumer-groups/%s/queues/%s/seek",
		url.PathEscape(consumerGroup), url.PathEscape(queueName))

	body := map[string]interface{}{}
	switch {
	case opts.ToEnd:
		body["toEnd"] = true
	case opts.Timestamp != "":
		body["timestamp"] = opts.Timestamp
	default:
		return nil, fmt.Errorf("seek requires either ToEnd or Timestamp")
	}

	return a.httpClient.Post(ctx, path, body)
}

// === System ===

// Health returns the health status.
func (a *Admin) Health(ctx context.Context) (map[string]interface{}, error) {
	return a.httpClient.Get(ctx, "/health", 0, "")
}

// Metrics returns Prometheus metrics.
func (a *Admin) Metrics(ctx context.Context) (string, error) {
	result, err := a.httpClient.Get(ctx, "/metrics", 0, "")
	if err != nil {
		return "", err
	}
	if raw, ok := result["raw"].(string); ok {
		return raw, nil
	}
	return "", nil
}

// GetSystemMetrics returns system metrics.
func (a *Admin) GetSystemMetrics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	query := url.Values{}
	if from != "" {
		query.Set("from", from)
	}
	if to != "" {
		query.Set("to", to)
	}

	path := "/api/v1/analytics/system-metrics"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// GetWorkerMetrics returns worker metrics.
func (a *Admin) GetWorkerMetrics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	query := url.Values{}
	if from != "" {
		query.Set("from", from)
	}
	if to != "" {
		query.Set("to", to)
	}

	path := "/api/v1/analytics/worker-metrics"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}

	return a.httpClient.Get(ctx, path, 0, "")
}

// SeekConsumerGroupPartition seeks a single partition of a consumer group:
// to a time when opts names one (Timestamp), else to its end. The server
// route is
// POST /api/v1/consumer-groups/:group/queues/:queue/partitions/:partition/seek.
//
// Wire shape, as SeekConsumerGroup's:
//
//	{ "toEnd": true }            // jump past the latest message
//	{ "timestamp": "2026-…" }    // jump to a specific time
//
// Up to 2.12.1 it sent an empty object, which the broker refuses (400, "Must
// specify toEnd=true or a timestamp").
func (a *Admin) SeekConsumerGroupPartition(ctx context.Context, consumerGroup, queueName, partition string, opts SeekConsumerGroupOptions) (map[string]interface{}, error) {
	path := fmt.Sprintf("/api/v1/consumer-groups/%s/queues/%s/partitions/%s/seek",
		url.PathEscape(consumerGroup), url.PathEscape(queueName), url.PathEscape(partition))
	body := map[string]interface{}{"toEnd": true}
	if !opts.ToEnd && opts.Timestamp != "" {
		body = map[string]interface{}{"timestamp": opts.Timestamp}
	}
	return a.httpClient.Post(ctx, path, body)
}

// PrometheusMetrics returns the raw text/plain Prometheus exposition served
// at /metrics/prometheus. The HTTP client surfaces non-JSON bodies via the
// "raw" key, which we unwrap here.
func (a *Admin) PrometheusMetrics(ctx context.Context) (string, error) {
	result, err := a.httpClient.Get(ctx, "/metrics/prometheus", 0, "")
	if err != nil {
		return "", err
	}
	if raw, ok := result["raw"].(string); ok {
		return raw, nil
	}
	return "", nil
}

// ListDLQParams contains filters for the DLQ inspection endpoint.
type ListDLQParams struct {
	Queue         string
	ConsumerGroup string
	Partition     string
	From          string
	To            string
	Limit         int
	Offset        int
}

// ListDLQ returns dead-lettered messages matching the filters.
// Server route: GET /api/v1/dlq
func (a *Admin) ListDLQ(ctx context.Context, params ListDLQParams) (map[string]interface{}, error) {
	query := url.Values{}
	if params.Queue != "" {
		query.Set("queue", params.Queue)
	}
	if params.ConsumerGroup != "" {
		query.Set("consumerGroup", params.ConsumerGroup)
	}
	if params.Partition != "" {
		query.Set("partition", params.Partition)
	}
	if params.From != "" {
		query.Set("from", params.From)
	}
	if params.To != "" {
		query.Set("to", params.To)
	}
	if params.Limit > 0 {
		query.Set("limit", strconv.Itoa(params.Limit))
	}
	if params.Offset > 0 {
		query.Set("offset", strconv.Itoa(params.Offset))
	}
	path := "/api/v1/dlq"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return a.httpClient.Get(ctx, path, 0, "")
}

// GetQueueLagAnalytics returns the per-queue pop-lag time series.
// Server route: GET /api/v1/analytics/queue-lag.
func (a *Admin) GetQueueLagAnalytics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	return a.getAnalytics(ctx, "/api/v1/analytics/queue-lag", from, to)
}

// GetQueueOpsAnalytics returns the per-queue push/pop/ack ops time series.
// Server route: GET /api/v1/analytics/queue-ops.
func (a *Admin) GetQueueOpsAnalytics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	return a.getAnalytics(ctx, "/api/v1/analytics/queue-ops", from, to)
}

// GetQueueParkedReplicas returns the parked-consumer counts per queue.
// Server route: GET /api/v1/analytics/queue-parked-replicas.
func (a *Admin) GetQueueParkedReplicas(ctx context.Context, from, to string) (map[string]interface{}, error) {
	return a.getAnalytics(ctx, "/api/v1/analytics/queue-parked-replicas", from, to)
}

// GetRetentionAnalytics returns the retention/cleanup analytics series.
// Server route: GET /api/v1/analytics/retention.
func (a *Admin) GetRetentionAnalytics(ctx context.Context, from, to string) (map[string]interface{}, error) {
	return a.getAnalytics(ctx, "/api/v1/analytics/retention", from, to)
}

// getAnalytics is the common shape for /api/v1/analytics/* endpoints which
// all accept ?from=&to= and return a JSON object with a series array.
func (a *Admin) getAnalytics(ctx context.Context, basePath, from, to string) (map[string]interface{}, error) {
	query := url.Values{}
	if from != "" {
		query.Set("from", from)
	}
	if to != "" {
		query.Set("to", to)
	}
	path := basePath
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return a.httpClient.Get(ctx, path, 0, "")
}
