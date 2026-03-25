# HDFS in Go – Project Context for AI Agents

## What This Project Is

A production-oriented Go implementation of an HDFS-like distributed file system.

---

## Core Concepts

- **NameNode**  
  Master node managing namespace and block metadata.
- **DataNode**  
  Worker node storing data blocks and handling I/O operations.
- **Blocks**  
  Large, fixed-size chunks of files, replicated across DataNodes.
- **Write-once-read-many**  
  Files are written once and then read many times; no random writes.
- **Replication**  
  Each block has multiple replicas; NameNode initiates re-replication on failures.
- **Rack-aware placement**  
  Replica placement rules balance reliability and bandwidth.

---

## Key Constraints

- Optimize for throughput and large files (not low-latency random access)
- Continuously expect and handle hardware and network failures
- Maintain clear separation between metadata (**NameNode**) and data (**DataNode**)

---

## Go Conventions

- Use standard Go project layout and idiomatic Go practices
- Prefer clear interfaces and small, focused packages
- Use explicit error handling and structured logging

---

## References

- [HDFS Architecture documentation](https://hadoop.apache.org/docs/r1.2.1/hdfs_design.html)
- Patterns of Distributed Systems catalog (Leader and Followers, Heartbeat, Lease, etc.)