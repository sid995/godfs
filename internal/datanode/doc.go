// Package datanode contains the DataNode (worker) implementation.
//
// Phase 3 responsibilities:
//   - Persist block bytes locally via `internal/block.BlockStore` (disk store).
//   - Serve block bytes to clients over gRPC (`ReadBlock`, `WriteBlock`, `DeleteBlock`).
//   - Register itself with the NameNode on startup so NameNode can return
//     client-routable replica addresses for allocated blocks.
//
// Heartbeats and block report driven re-replication are explicitly out of
// Phase 3 scope.
package datanode
