// Package version holds the build version string for godfs binaries.
package version

// Version is the semantic version of the build (overridden at link time if desired).
// 0.1.x corresponds to Phase 1 (local block store); 0.2.x corresponds to Phase 2 (in-memory metadata).
var Version = "0.2.0"
