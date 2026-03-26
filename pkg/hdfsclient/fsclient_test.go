package hdfsclient_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sid995/godfs/internal/block"
	dngrpc "github.com/sid995/godfs/internal/datanode/grpcserver"
	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	nngrpc "github.com/sid995/godfs/internal/namenode/grpcserver"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
	"github.com/sid995/godfs/pkg/hdfsclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestFileSystemClient(t *testing.T) {
	// Integration-style test for the networked FileSystemClient:
	// it spins up in-process gRPC servers for a NameNode and DataNode, registers
	// the DataNode, then runs the full file lifecycle and directory operations.
	ctx := context.Background()

	bs := block.NewMemoryStore()
	metaStore := metadata.NewMemoryStore()
	nnService := service.NewNameNodeService(metaStore)

	lisNN, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen namenode: %v", err)
	}
	lisDN, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen datanode: %v", err)
	}

	srvNN := grpc.NewServer()
	godfsv1.RegisterNameNodeServer(srvNN, &nngrpc.Server{NN: nnService})
	go func() {
		if err := srvNN.Serve(lisNN); err != nil {
			t.Logf("namenode serve: %v", err)
		}
	}()

	srvDN := grpc.NewServer()
	godfsv1.RegisterDataNodeServer(srvDN, &dngrpc.Server{Store: bs})
	go func() {
		if err := srvDN.Serve(lisDN); err != nil {
			t.Logf("datanode serve: %v", err)
		}
	}()

	t.Cleanup(func() {
		srvNN.GracefulStop()
		srvDN.GracefulStop()
	})

	regCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	regConn, err := grpc.NewClient(lisNN.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial namenode for register: %v", err)
	}
	t.Cleanup(func() { _ = regConn.Close() })
	nnReg := godfsv1.NewNameNodeClient(regConn)
	_, err = nnReg.RegisterDataNode(regCtx, &godfsv1.RegisterDataNodeRequest{
		DatanodeId: "test-dn",
		RpcAddress: lisDN.Addr().String(),
	})
	if err != nil {
		t.Fatalf("RegisterDataNode: %v", err)
	}

	client, err := hdfsclient.NewFileSystemClient(lisNN.Addr().String())
	if err != nil {
		t.Fatalf("NewFileSystemClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	t.Run("FullFileLifecycle", func(t *testing.T) {
		testFullFileLifecycle(t, ctx, client, bs)
	})

	t.Run("DirectoryOperations", func(t *testing.T) {
		testDirectoryOperations(t, ctx, client)
	})

	t.Run("ErrorCases", func(t *testing.T) {
		testErrorCases(t, ctx, client)
	})
}

func testFullFileLifecycle(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient, bs block.BlockStore) {
	const testPath = "/testfile.txt"
	const replication = 3

	if err := client.CreateFile(ctx, testPath, replication); err != nil {
		t.Fatalf("CreateFile: %v", err)
	}

	data1 := []byte("hello from block 1")
	blockID1, err := client.WriteBlock(ctx, testPath, data1)
	if err != nil {
		t.Fatalf("WriteBlock1: %v", err)
	}

	data2 := []byte("and block 2 with more content")
	blockID2, err := client.WriteBlock(ctx, testPath, data2)
	if err != nil {
		t.Fatalf("WriteBlock2: %v", err)
	}

	if err := client.CompleteFile(ctx, testPath); err != nil {
		t.Fatalf("CompleteFile: %v", err)
	}

	readData, err := client.ReadFile(ctx, testPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	expected := append(data1, data2...)
	if string(readData) != string(expected) {
		t.Errorf("Read mismatch: got %q, want %q", readData, expected)
	}

	info, err := client.GetFileInfo(ctx, testPath)
	if err != nil {
		t.Fatalf("GetFileInfo: %v", err)
	}
	if info.Size != int64(len(expected)) || info.Replication != replication || info.IsDir {
		t.Errorf("unexpected FileInfo: %+v", info)
	}

	if _, err := bs.Get(ctx, blockID1); err != nil {
		t.Errorf("block1 not in BlockStore: %v", err)
	}
	if _, err := bs.Get(ctx, blockID2); err != nil {
		t.Errorf("block2 not in BlockStore: %v", err)
	}
}

func testDirectoryOperations(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient) {
	if err := client.Mkdir(ctx, "/docs"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	if err := client.Mkdir(ctx, "/docs/project"); err != nil {
		t.Fatalf("Mkdir nested: %v", err)
	}

	if err := client.CreateFile(ctx, "/docs/project/readme.txt", 2); err != nil {
		t.Fatalf("CreateFile in dir: %v", err)
	}

	entries, err := client.ListDir(ctx, "/docs")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "project" {
		t.Errorf("unexpected dir listing: %+v", entries)
	}

	info, err := client.GetFileInfo(ctx, "/docs")
	if err != nil {
		t.Fatalf("Stat dir: %v", err)
	}
	if !info.IsDir {
		t.Error("expected IsDir=true for directory")
	}
}

func testErrorCases(t *testing.T, ctx context.Context, client *hdfsclient.FileSystemClient) {
	if _, err := client.ReadFile(ctx, "/missing.txt"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("read missing: got %v, want ErrNotFound", err)
	}

	if err := client.CreateFile(ctx, "/dup.txt", 3); err != nil {
		t.Fatal(err)
	}
	if err := client.CreateFile(ctx, "/dup.txt", 3); !errors.Is(err, metadata.ErrAlreadyExists) {
		t.Errorf("duplicate create: got %v, want ErrAlreadyExists", err)
	}

	if _, err := client.WriteBlock(ctx, "/missing.txt", []byte("data")); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("write to missing: got %v, want ErrNotFound", err)
	}

	if err := client.CompleteFile(ctx, "/missing2.txt"); !errors.Is(err, metadata.ErrNotFound) {
		t.Errorf("complete missing: got %v, want ErrNotFound", err)
	}
}
