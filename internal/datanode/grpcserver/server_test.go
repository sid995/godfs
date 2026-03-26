package grpcserver

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/sid995/godfs/internal/block"
	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestWriteReadBlock_roundTrip(t *testing.T) {
	// This test validates the DataNode gRPC block service contract:
	// - WriteBlock (client-streaming) stores bytes under the provided block_id.
	// - ReadBlock (server-streaming) returns the same bytes for offset=0 length=0.
	ctx := context.Background()
	store := block.NewMemoryStore()

	const bufSize = 1024 * 1024
	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	godfsv1.RegisterDataNodeServer(srv, &Server{Store: store})
	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("serve: %v", err)
		}
	}()
	t.Cleanup(func() { srv.Stop() })

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := godfsv1.NewDataNodeClient(conn)
	const blockID = "blk-test-1"
	payload := []byte("hello datanode grpc")

	ws, err := client.WriteBlock(ctx)
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := ws.Send(&godfsv1.WriteBlockChunk{BlockId: blockID}); err != nil {
		t.Fatal(err)
	}
	if err := ws.Send(&godfsv1.WriteBlockChunk{Data: payload}); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.CloseAndRecv(); err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}

	rs, err := client.ReadBlock(ctx, &godfsv1.ReadBlockRequest{BlockId: blockID, Offset: 0, Length: 0})
	if err != nil {
		t.Fatalf("ReadBlock: %v", err)
	}
	var got []byte
	for {
		ch, rerr := rs.Recv()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("Recv: %v", rerr)
		}
		got = append(got, ch.GetData()...)
	}
	if string(got) != string(payload) {
		t.Fatalf("read back: got %q want %q", got, payload)
	}
}
