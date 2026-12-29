package queen

// Default configuration values for Queen Client.
// Convention:
// - Properties with "Millis" suffix → milliseconds
// - Properties with "Seconds" suffix → seconds
// - Properties without suffix (time-related) → seconds

// ClientDefaults contains default values for client configuration.
var ClientDefaults = ClientConfig{
	TimeoutMillis:           30000,    // 30 seconds
	RetryAttempts:           3,        // 3 retry attempts
	RetryDelayMillis:        1000,     // 1 second initial delay (exponential backoff)
	LoadBalancingStrategy:   "namespace", // 'round-robin', 'session', 'affinity', or 'namespace'
	AffinityHashRing:        128,      // Number of virtual nodes per server for affinity strategy
	EnableFailover:          true,     // Auto-failover to other servers
	HealthRetryAfterMillis:  5000,     // Retry unhealthy backends after 5 seconds
}

// QueueDefaults contains default values for queue configuration.
var QueueDefaults = QueueConfig{
	LeaseTime:                 300,   // 5 minutes (seconds)
	RetryLimit:                3,     // Max 3 retries before DLQ
	RetryDelayMillis:          1000,  // 1 second before a failed message comes back (milliseconds)
	Priority:                  0,     // Default priority
	DelayedProcessing:         0,     // No delay (seconds)
	WindowBuffer:              0,     // No window buffering (seconds)
	MaxSize:                   0,     // No limit on messages per queue
	RetentionSeconds:          0,     // No retention (keep forever)
	CompletedRetentionSeconds: 0,     // No retention for completed messages
	MaxWaitTimeSeconds:        0,     // Messages are never deleted for age alone
	DedupWindowSeconds:        3600,  // 1 hour dedup window per transactionId (seconds)
	RetentionEnabled:          false, // Retention/cleanup disabled by default
	DeadLetterQueue:           false, // Poison messages dropped (not dead-lettered) by default
	DlqAfterMaxRetries:        false, // DLQ-after-max-retries trigger off by default
	EncryptionEnabled:         false, // No encryption by default
}

// ConsumeDefaults contains default values for consume operations.
//
// Batch and MaxPartitions are the AUTOPILOT-OFF defaults. With autopilot on
// (the default since 1.2), a knob the caller left unset is not defaulted here
// at all: it is omitted from the request and sized by the broker. These two
// values are what comes back with QueueBuilder.Autopilot(false) or
// QUEEN_SDK_POP_AUTOPILOT=off.
var ConsumeDefaults = ConsumeOptions{
	Concurrency:   1,     // Single worker
	Batch:         1,     // One message at a time (autopilot off only)
	AutoAck:       true,  // Client-side auto-ack (NOT sent to server)
	Wait:          true,  // Long polling enabled
	TimeoutMillis: 30000, // 30 seconds long poll timeout
	Limit:         0,     // No limit (run forever) - 0 means no limit
	IdleMillis:    0,     // No idle timeout - 0 means no timeout
	RenewLease:    false, // No auto-renewal
	Each:          false, // Process as batch by default
	MaxPartitions: 1,     // v4 multi-partition pop cap (autopilot off only)
	Conflation:    false, // Last-value delivery off (group policy, opt-in)
}

// PopDefaults contains default values for pop operations. As with
// ConsumeDefaults, Batch and MaxPartitions here are the autopilot-off values.
var PopDefaults = PopOptions{
	Batch:            1,     // One message (autopilot off only)
	Wait:             false, // No long polling (immediate return)
	TimeoutMillis:    30000, // 30 seconds if wait=true
	CommitOnDelivery: false, // Leased pop: the caller acks what it returns
	MaxPartitions:    1,     // v4 multi-partition pop cap (autopilot off only)
	Conflation:       false, // Last-value delivery off (group policy, opt-in)
}

// BufferDefaults contains default values for buffer configuration.
var BufferDefaults = BufferConfig{
	MessageCount:     100,  // Flush after 100 messages
	TimeMillis:       1000, // Or flush after 1 second
	MaxSize:          400,  // Backpressure: Add blocks past this (4 x MessageCount)
	RetryDelayMillis: 250,  // Wait between retries of a failed flush batch
}

// DefaultPartition is the default partition name.
const DefaultPartition = "Default"

// QueueModeConsumerGroup is the consumer group name used when no group is specified.
const QueueModeConsumerGroup = "__QUEUE_MODE__"

// AckStatusCompleted is the status for successful message processing.
const AckStatusCompleted = "completed"

// AckStatusFailed is the status for failed message processing.
const AckStatusFailed = "failed"

// SubscriptionModeAll includes all messages (historical + new).
const SubscriptionModeAll = "all"

// SubscriptionModeNew skips historical messages, starts from new.
const SubscriptionModeNew = "new"

// SubscriptionModeNewOnly is an alias for SubscriptionModeNew.
const SubscriptionModeNewOnly = "new-only"

// SubscriptionFromNow starts subscription from current time.
const SubscriptionFromNow = "now"
