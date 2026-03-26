package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"github.com/sid995/godfs/internal/namenode/grpcserver"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
	"github.com/sid995/godfs/internal/version"
	"google.golang.org/grpc"
)

// main starts the NameNode process (control plane).
//
// Phase 3 currently provides:
//   - An in-memory `metadata.MemoryStore` (no persistence yet).
//   - A DataNode registration RPC (`RegisterDataNode`) so the NameNode can
//     return client-routable `rpc_address` values for allocated blocks.
//   - A gRPC server that exposes metadata operations and block allocation.
func main() {
	listen := flag.String("listen", envOrDefault("GODFS_NAMENODE_LISTEN", ":50051"), "gRPC listen address")
	printVer := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *printVer {
		_, _ = fmt.Fprintf(os.Stdout, "godfs namenode %s\n", version.Version)
		return
	}

	// Use JSON structured logs so RPC calls can be correlated in production.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// === Explanation of This Section ===
	//
	// This section is the main initialization and startup logic for the NameNode service
	// in the HDFS-like system. It is responsible for:
	//   1. Setting up the metadata storage for the namespace (currently in-memory).
	//   2. Creating the NameNode service instance which exposes the API logic.
	//   3. Binding the gRPC server to the requested address.
	//   4. Registering the NameNode RPC server handlers (so that remote clients/DataNodes can connect).
	//   5. Adding a logging interceptor to all RPCs for observability.
	//   6. Launching the server and managing graceful shutdown on interrupt signals.
	//
	// -- Step-by-step explanation:
	//
	// 1. Allocate an in-memory store for metadata. This object implements the
	//    MetadataStore interface and is responsible for all filesystem namespace
	//    management (directories, files, block mappings) for this NameNode process.
	meta := metadata.NewMemoryStore()
	// 2. Construct the NameNode service implementation, which will back the gRPC handlers.
	nn := service.NewNameNodeService(meta)

	// 3. Listen on the TCP network address provided by flags/environment (default ":50051").
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		// Fail fast with a structured log message if binding fails (port in use, permissions, etc).
		logger.Error("listen failed", "addr", *listen, "error", err)
		os.Exit(1)
	}

	// 4. Build the gRPC server. This attaches a unary RPC interceptor that logs
	//    every method call and any resulting RPC errors, for monitoring/supportability.
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(loggingUnaryInterceptor(logger)),
	)

	// 5. Register the NameNode gRPC server implementation, binding the service logic (nn)
	//    to the gRPC transport/server.
	godfsv1.RegisterNameNodeServer(srv, &grpcserver.Server{NN: nn})

	// 6. Log a structured message indicating startup and serve address/version.
	logger.Info("namenode starting", "listen", lis.Addr().String(), "version", version.Version)

	// 7. Serve the gRPC server in a background goroutine. If the server crashes, log and exit.
	go func() {
		if err := srv.Serve(lis); err != nil {
			logger.Error("grpc serve", "error", err)
			os.Exit(1)
		}
	}()

	// 8. Await OS signals for graceful process termination (SIGINT/SIGTERM).
	// Wait for a termination signal from the operating system (SIGINT or SIGTERM).
	// First, create a channel to receive OS signals.
	sigCh := make(chan os.Signal, 1)
	// Register to receive notifications for interrupt (Ctrl+C) and terminate signals.
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	// Block until a signal is received, pausing shutdown logic until this point.
	<-sigCh
	// A termination signal shuts down the gRPC server gracefully.
	logger.Info("namenode shutting down")

	// 9. Create a channel to signal graceful shutdown completion.
	stopped := make(chan struct{})
	// Launch a goroutine to gracefully stop the gRPC server and close the channel.
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()

	// 10. Block until either the graceful shutdown completes or a timeout occurs.
	// Select statement to wait for either the shutdown completion signal or a timeout.
	select {
	// If the shutdown completes, exit the select block.
	case <-stopped:
	case <-time.After(15 * time.Second):
		logger.Warn("graceful stop timeout, forcing stop")
		srv.Stop()
	}
	logger.Info("namenode stopped")
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func loggingUnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		logger.Info("rpc", "method", info.FullMethod)
		resp, err := handler(ctx, req)
		if err != nil {
			logger.Warn("rpc error", "method", info.FullMethod, "error", err)
		}
		return resp, err
	}
}
