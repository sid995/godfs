package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/sid995/godfs/internal/block"
	dngrpc "github.com/sid995/godfs/internal/datanode/grpcserver"
	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"github.com/sid995/godfs/internal/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	// main starts the DataNode process (data plane).
	//
	// Phase 3 behavior:
	// - Provide a gRPC DataNode service for block reads/writes.
	// - Store blocks locally using a disk-backed BlockStore.
	// - Register with the NameNode at startup so metadata responses include
	//   a client-routable `rpc_address` for the DataNode.
	listen := flag.String("listen", envOrDefault("GODFS_DATANODE_LISTEN", ":50052"), "gRPC bind address")
	advertise := flag.String("advertise-addr", os.Getenv("GODFS_DATANODE_ADVERTISE"), "RPC address clients use (default: localhost:<listen-port>)")
	blockDir := flag.String("block-data-dir", envOrDefault("GODFS_BLOCK_DATA_DIR", filepath.Join(".", "godfs-data", "blocks")), "block storage root")
	namenode := flag.String("namenode", envOrDefault("GODFS_NAMENODE", "localhost:50051"), "NameNode gRPC address")
	datanodeID := flag.String("datanode-id", envOrDefault("GODFS_DATANODE_ID", defaultDataNodeID()), "stable DataNode identity")
	printVer := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *printVer {
		_, _ = fmt.Fprintf(os.Stdout, "godfs datanode %s\n", version.Version)
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	store, err := block.NewDiskStore(*blockDir)
	if err != nil {
		logger.Error("block store", "error", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("listen failed", "addr", *listen, "error", err)
		os.Exit(1)
	}

	advAddr := *advertise
	if advAddr == "" {
		advAddr = defaultAdvertiseAddr(lis.Addr())
	}

	conn, err := grpc.NewClient(*namenode, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("dial namenode", "addr", *namenode, "error", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	nn := godfsv1.NewNameNodeClient(conn)
	regCtx, regCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer regCancel()
	_, err = nn.RegisterDataNode(regCtx, &godfsv1.RegisterDataNodeRequest{
		DatanodeId: *datanodeID,
		RpcAddress: advAddr,
	})
	if err != nil {
		logger.Error("register with namenode", "error", err)
		os.Exit(1)
	}
	logger.Info("registered with namenode", "datanode_id", *datanodeID, "rpc_address", advAddr)

	srv := grpc.NewServer()
	godfsv1.RegisterDataNodeServer(srv, &dngrpc.Server{Store: store})

	logger.Info("datanode starting", "listen", lis.Addr().String(), "advertise", advAddr, "version", version.Version)

	go func() {
		if err := srv.Serve(lis); err != nil {
			logger.Error("grpc serve", "error", err)
			os.Exit(1)
		}
	}()

	// Wait for process termination signals and shut down gRPC gracefully.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("datanode shutting down")

	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(15 * time.Second):
		logger.Warn("graceful stop timeout, forcing stop")
		srv.Stop()
	}
	logger.Info("datanode stopped")
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func defaultDataNodeID() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "datanode-1"
	}
	return "dn-" + h
}

func defaultAdvertiseAddr(addr net.Addr) string {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return addr.String()
	}
	host := tcp.IP.String()
	if host == "0.0.0.0" || host == "::" {
		host = "localhost"
	}
	return net.JoinHostPort(host, fmt.Sprintf("%d", tcp.Port))
}
