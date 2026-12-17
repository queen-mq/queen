// Layer 3 real-binary chaos & Porcupine linearizability suite for QueenMQ
// namespaces (multi-group Raft, 2PC cross-steps, Phase 5 partial cache, Go
// client namespace routing).
//
// Kept separate from test/raft/checker/ (which stays stdlib-only for VM rsync).
// Run with GOWORK=off from this directory (see README.md).
module queen/test/raft/porcupine

go 1.24.0

require (
	github.com/anishathalye/porcupine v1.3.1
	github.com/smartpricing/queen/clients/client-go/v2 v2.0.0-00010101000000-000000000000
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.19.2 // indirect
)

replace github.com/smartpricing/queen/clients/client-go/v2 => ../../../clients/client-go
