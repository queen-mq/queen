package queen

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// JobProgress is an absolute snapshot for one attempt. Queued uses attempt zero.
type JobProgress struct {
	Queue      string `json:"queue"`
	Class      string `json:"class"`
	Status     string `json:"status"`
	Generation int64  `json:"generation"`
	Attempt    int64  `json:"attempt"`
	Processed  *int64 `json:"processed,omitempty"`
	Total      *int64 `json:"total,omitempty"`
	Phase      string `json:"phase,omitempty"`
	UpdatedAt  string `json:"updated_at"`
}

func progressKey(id string, namespace []string) (string, string, error) {
	if !IsValidUUID(id) {
		return "", "", errors.New("job progress requires a UUID")
	}
	ns := "queen-metrics"
	if len(namespace) > 1 {
		return "", "", errors.New("expected one progress namespace")
	}
	if len(namespace) == 1 {
		ns = namespace[0]
	}
	return ns, "progress/v1/" + strings.ToLower(id), nil
}

// GetProgress returns nil for an absent or expired UUID. A read-only credential suffices.
func (q *Queen) GetProgress(ctx context.Context, id string, namespace ...string) (*JobProgress, error) {
	ns, key, err := progressKey(id, namespace)
	if err != nil {
		return nil, err
	}
	row, err := q.KV().Get(ctx, ns, key)
	if err != nil || !row.Found {
		return nil, err
	}
	var snapshot JobProgress
	if err := json.Unmarshal(row.Value, &snapshot); err != nil {
		return nil, err
	}
	return &snapshot, nil
}

// ReportProgress returns false without error if a newer attempt or a finished attempt won.
func (q *Queen) ReportProgress(ctx context.Context, id string, update JobProgress, namespace ...string) (bool, error) {
	ns, key, err := progressKey(id, namespace)
	if err != nil {
		return false, err
	}
	count := func(n int64) bool { return n >= 0 && n <= 1<<53-1 }
	switch update.Status {
	case "queued", "running", "retrying", "completed", "failed":
	default:
		return false, errors.New("invalid progress status")
	}
	if update.Queue == "" || !count(update.Generation) || !count(update.Attempt) || (update.Status == "queued") != (update.Attempt == 0) ||
		(update.Processed != nil && !count(*update.Processed)) || (update.Total != nil && (!count(*update.Total) || (update.Processed != nil && *update.Total < *update.Processed))) {
		return false, errors.New("invalid job progress")
	}
	if update.Class == "" {
		update.Class = update.Queue
	}
	update.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	snapshot := update
	closing := update.Status != "running" && update.Status != "queued"
	tries := 4
	if closing {
		tries = 16
	}
	var expect int64
	for i := 0; i < tries; i++ {
		row, err := q.KV().Put(ctx, ns, key, snapshot, TTLSeconds(86400), KVWriteOptions{Expect: &expect})
		if err != nil || row.Applied {
			return row.Applied, err
		}
		var old JobProgress
		if row.Version <= 0 || json.Unmarshal(row.Value, &old) != nil || old.Status == "" {
			return false, errors.New("invalid KV progress conflict: " + row.Reason)
		}
		if update.Generation < old.Generation || (update.Generation == old.Generation && (update.Attempt < old.Attempt || (update.Attempt == old.Attempt && old.Status != "running"))) {
			return false, nil
		}
		if update.Generation == old.Generation && update.Attempt == old.Attempt {
			snapshot = update
			if snapshot.Processed == nil {
				snapshot.Processed = old.Processed
			}
			if snapshot.Total == nil {
				snapshot.Total = old.Total
			}
			if snapshot.Phase == "" {
				snapshot.Phase = old.Phase
			}
			backwards := update.Processed != nil && old.Processed != nil && *update.Processed < *old.Processed
			if backwards || (snapshot.Total != nil && snapshot.Processed != nil && *snapshot.Processed > *snapshot.Total) {
				if !closing {
					return false, nil
				}
				snapshot.Processed, snapshot.Total, snapshot.Phase = old.Processed, old.Total, old.Phase
			}
		}
		expect = row.Version
	}
	return false, errors.New("concurrent job progress updates")
}
