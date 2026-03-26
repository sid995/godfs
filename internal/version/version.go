// Package version holds the build version string for godfs binaries.
package version

// Version is the semantic version of the build (overridden at link time if desired).
// 0.1.x — Phase 1 (block store); 0.2.x — Phase 2 (metadata); 0.3.x — Phase 3 (gRPC network split).
var Version = "0.3.0"
