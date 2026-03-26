// Package namenode contains the NameNode (control-plane) implementation.
//
// The NameNode is responsible for:
// - managing the filesystem namespace (directories, files, lifecycle state),
// - tracking which blocks belong to which files, and
// - tracking where those blocks are stored (DataNode replica locations).
//
// Architecture in this repo:
//   - `metadata`: the in-process metadata model implementing MetadataStore.
//   - `service`: NameNodeService, which adds business logic (e.g. block id
//     allocation and DataNode registration glue).
//   - `grpcserver`: transport layer that exposes NameNodeService via gRPC.
package namenode
