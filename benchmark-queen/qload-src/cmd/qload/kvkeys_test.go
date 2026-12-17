package main

import (
	"encoding/json"
	"testing"
	"time"
)

// -txn-kv-keys K: each transaction body carries one more KV put, "<pipeline>-<i>" with i walking 0..K-1 in turn,
// beside the per-entity keys of -txn-kv.
func TestTxnKVKeysRotate(t *testing.T) {
	w := &txnWorkers{qf: &queenFlags{txnWire: "json", txnKV: true, kvKeys: 2, kvNs: "customers", kvKeysTTL: time.Hour},
		in: "workflows.orders", out: "workflows.orders-done", kvPrefix: "orders"}
	msgs := []qmsg{{TransactionID: "a", PartitionID: "p", LeaseID: "l", Partition: "p1", Data: []byte(`{"x":1}`)},
		{TransactionID: "b", PartitionID: "q", LeaseID: "l", Partition: "p2", Data: []byte(`{"x":2}`)}}
	var got []string
	for i := 0; i < 3; i++ {
		b, err := w.body(0, msgs)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			KV []struct {
				Ns  string `json:"ns"`
				Key string `json:"key"`
				TTL int    `json:"ttlSeconds"`
			} `json:"kv"`
		}
		if err := json.Unmarshal(b, &body); err != nil {
			t.Fatalf("body is not JSON: %v\n%s", err, b)
		}
		if len(body.KV) != 3 { // two entities + the customer key
			t.Fatalf("kv ops %d, want 3: %s", len(body.KV), b)
		}
		last := body.KV[2]
		if last.Ns != "customers" || last.TTL != 3600 {
			t.Fatalf("customer key op %+v", last)
		}
		got = append(got, last.Key)
	}
	if got[0] != "orders-0" || got[1] != "orders-1" || got[2] != "orders-0" {
		t.Fatalf("keys %v, want orders-0, orders-1, orders-0", got)
	}
}
