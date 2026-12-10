package queen

import "testing"

// Seek against a scripted server: the broker refuses a seek body that names
// neither the end nor a time (400, "Must specify toEnd=true or a timestamp"),
// so what is at stake is the body each seek sends.

func TestSeekConsumerGroupPartitionSendsToEndByDefault(t *testing.T) {
	srv := newCaptureServer(t, okJSON(`{"success":true,"partitionsUpdated":1}`))
	client := newWireClient(t, srv.URL)
	if _, err := client.Admin().SeekConsumerGroupPartition(kvCtx(t), "audit", "events", "o-1",
		SeekConsumerGroupOptions{}); err != nil {
		t.Fatalf("seek: %v", err)
	}
	req := srv.only(t)
	if req.Method != "POST" || req.Path != "/api/v1/consumer-groups/audit/queues/events/partitions/o-1/seek" {
		t.Fatalf("request: %s %s", req.Method, req.Path)
	}
	assertJSONBody(t, req.Body, `{"toEnd":true}`)
}

func TestSeekConsumerGroupPartitionSendsItsTime(t *testing.T) {
	srv := newCaptureServer(t, okJSON(`{"success":true,"partitionsUpdated":1}`))
	client := newWireClient(t, srv.URL)
	if _, err := client.Admin().SeekConsumerGroupPartition(kvCtx(t), "audit", "events", "o-1",
		SeekConsumerGroupOptions{Timestamp: "2026-12-09T08:00:00Z"}); err != nil {
		t.Fatalf("seek: %v", err)
	}
	assertJSONBody(t, srv.only(t).Body, `{"timestamp":"2026-12-09T08:00:00Z"}`)
}

func TestSeekConsumerGroupPartitionToEndWinsOverATime(t *testing.T) {
	srv := newCaptureServer(t, okJSON(`{"success":true,"partitionsUpdated":1}`))
	client := newWireClient(t, srv.URL)
	if _, err := client.Admin().SeekConsumerGroupPartition(kvCtx(t), "audit", "events", "o-1",
		SeekConsumerGroupOptions{ToEnd: true, Timestamp: "2026-12-09T08:00:00Z"}); err != nil {
		t.Fatalf("seek: %v", err)
	}
	assertJSONBody(t, srv.only(t).Body, `{"toEnd":true}`)
}

func TestSeekConsumerGroupSendsToEndOrItsTime(t *testing.T) {
	srv := newCaptureServer(t)
	client := newWireClient(t, srv.URL)
	if _, err := client.Admin().SeekConsumerGroup(kvCtx(t), "audit", "events",
		SeekConsumerGroupOptions{ToEnd: true}); err != nil {
		t.Fatalf("seek: %v", err)
	}
	if _, err := client.Admin().SeekConsumerGroup(kvCtx(t), "audit", "events",
		SeekConsumerGroupOptions{Timestamp: "2026-12-09T08:00:00Z"}); err != nil {
		t.Fatalf("seek: %v", err)
	}
	reqs := srv.requests()
	if len(reqs) != 2 || reqs[0].Path != "/api/v1/consumer-groups/audit/queues/events/seek" {
		t.Fatalf("requests: %+v", reqs)
	}
	assertJSONBody(t, reqs[0].Body, `{"toEnd":true}`)
	assertJSONBody(t, reqs[1].Body, `{"timestamp":"2026-12-09T08:00:00Z"}`)
}
