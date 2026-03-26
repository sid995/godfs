// Package hdfsclient provides the client library for godfs.
//
// FileSystemClient dials the NameNode for metadata (gRPC) and DataNodes
// for block read/write/delete (gRPC), matching the HDFS control/data plane
// split.
//
// This client is designed for the Phase 2/3 consistency model:
//   - Write-once-read-many lifecycle: clients create + upload blocks, then
//     call CompleteFile to mark the file immutable.
//   - For Phase 3, replication is effectively 1, so the NameNode returns a
//     single DataNode replica location for each allocated block.
package hdfsclient
