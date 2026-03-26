package grpcserver

import (
	"context"
	"io"

	"github.com/sid995/godfs/internal/block"
	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"github.com/sid995/godfs/internal/grpcutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// readChunkSize controls how many bytes each streamed ReadBlockChunk carries.
// It is intentionally small enough to avoid large per-message allocations while
// still being efficient for throughput.
const readChunkSize = 32 * 1024

// Server implements godfsv1.DataNodeServer using a local block.BlockStore.
//
// Phase 3 note:
//   - There is no replication pipeline yet. A block's bytes are treated as immutable.
//   - Reads and writes operate on whole blocks; offsets/length are applied by
//     slicing the stored bytes (the disk store itself remains full-block).
type Server struct {
	godfsv1.UnimplementedDataNodeServer
	Store block.BlockStore
}

// ReadBlock streams block bytes for the range [offset, offset+length).
//
// Semantics:
//   - `offset` is validated against the stored block length.
//   - `length == 0` means "to end of block" (matching typical HDFS-like APIs).
//   - The handler reads the full block from the underlying BlockStore and then
//     slices to the requested range. This keeps the RPC contract simple for Phase 3.
func (s *Server) ReadBlock(req *godfsv1.ReadBlockRequest, stream godfsv1.DataNode_ReadBlockServer) error {
	ctx := stream.Context()
	blockID := req.GetBlockId()
	if blockID == "" {
		return status.Error(codes.InvalidArgument, "block_id required")
	}

	data, err := s.Store.Get(ctx, blockID)
	if err != nil {
		return grpcutil.ErrorToStatus(err)
	}

	off := req.GetOffset()
	if off < 0 || off > int64(len(data)) {
		return status.Error(codes.OutOfRange, "offset out of range")
	}
	remain := data[off:]
	length := req.GetLength()
	if length > 0 {
		// Caller requested a specific byte length; ensure it doesn't exceed the block.
		if length > int64(len(remain)) {
			return status.Error(codes.OutOfRange, "length extends past block")
		}
		remain = remain[:length]
	}
	// length == 0 means read from offset to end of block

	for start := 0; start < len(remain); start += readChunkSize {
		end := start + readChunkSize
		if end > len(remain) {
			end = len(remain)
		}
		chunk := remain[start:end]
		if err := stream.Send(&godfsv1.ReadBlockChunk{Data: chunk}); err != nil {
			return err
		}
	}
	return nil
}

// WriteBlock receives a client-streaming RPC and stores the resulting bytes
// as a new immutable block.
//
// Stream contract:
// - The *first* received message must include `block_id`.
// - Subsequent messages are treated as data chunks.
// - All bytes are buffered in memory and written to the BlockStore once.
//
// Phase 3 trade-off:
// Buffering simplifies the implementation given the current BlockStore interface
// (`Put(ctx, blockID, data []byte)` is full-block). Streaming-to-disk can be added
// later by extending the block store API.
func (s *Server) WriteBlock(stream godfsv1.DataNode_WriteBlockServer) error {
	ctx := stream.Context()
	var blockID string
	var buf []byte

	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if id := msg.GetBlockId(); id != "" {
			// Capture the block id once; reject attempts to change it mid-stream.
			if blockID == "" {
				blockID = id
			} else if id != blockID {
				return status.Error(codes.InvalidArgument, "conflicting block_id in stream")
			}
		}
		if len(msg.GetData()) > 0 {
			buf = append(buf, msg.GetData()...)
		}
	}

	if blockID == "" {
		return status.Error(codes.InvalidArgument, "block_id required in first chunk")
	}

	if err := s.Store.Put(ctx, blockID, buf); err != nil {
		return grpcutil.ErrorToStatus(err)
	}

	return stream.SendAndClose(&godfsv1.WriteBlockResponse{BytesWritten: int64(len(buf))})
}

// DeleteBlock removes a previously written block from local storage.
//
// In Phase 3, DeleteFile best-effort deletes are driven from the client after
// the NameNode removes file metadata.
func (s *Server) DeleteBlock(ctx context.Context, req *godfsv1.DeleteBlockRequest) (*godfsv1.DeleteBlockResponse, error) {
	if req.GetBlockId() == "" {
		return nil, status.Error(codes.InvalidArgument, "block_id required")
	}
	if err := s.Store.Delete(ctx, req.GetBlockId()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.DeleteBlockResponse{}, nil
}
