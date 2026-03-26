// Package namenode contains the NameNode implementation.
//
// It is organized into subpackages:
//   - metadata: namespace management and block mappings (MetadataStore, MemoryStore)
//   - service: high-level NameNode business logic (NameNodeService)
//
// Phase 2 implemented the in-memory metadata layer following the HDFS
// write-once-read-many model.
package namenode
