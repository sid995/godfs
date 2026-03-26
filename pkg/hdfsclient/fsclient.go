package hdfsclient

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"github.com/sid995/godfs/internal/grpcutil"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// FileSystemClient is a network client for Phase 3.
//
// It implements the HDFS-like control/data plane split:
// - Control plane: unary calls to NameNode for metadata and block locations.
// - Data plane: direct streaming calls to DataNodes for block bytes.
//
// Phase 3 constraints:
//   - Replication is effectively 1 (NameNode returns one replica).
//   - Writes are full-block `BlockStore.Put` operations; the client streams to
//     the DataNode only to avoid overly large unary RPCs.
type FileSystemClient struct {
	nn       godfsv1.NameNodeClient
	nnConn   *grpc.ClientConn
	dialOpts []grpc.DialOption

	mu      sync.Mutex
	dnConns map[string]*grpc.ClientConn
}

// NewFileSystemClient dials the NameNode at `namenodeAddr` (e.g. "localhost:50051").
//
// The client also lazily dials DataNodes as it receives `rpc_address` values
// from AllocateBlock/GetBlockLocations.
func NewFileSystemClient(namenodeAddr string, opts ...grpc.DialOption) (*FileSystemClient, error) {
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	dialOpts = append(dialOpts, opts...)

	conn, err := grpc.NewClient(namenodeAddr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dial namenode: %w", err)
	}

	return &FileSystemClient{
		nn:       godfsv1.NewNameNodeClient(conn),
		nnConn:   conn,
		dialOpts: dialOpts,
		dnConns:  make(map[string]*grpc.ClientConn),
	}, nil
}

// Close releases gRPC connections.
func (c *FileSystemClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, dc := range c.dnConns {
		_ = dc.Close()
	}
	c.dnConns = nil
	if c.nnConn != nil {
		err := c.nnConn.Close()
		c.nnConn = nil
		return err
	}
	return nil
}

func (c *FileSystemClient) dataNodeConn(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Connection cache avoids re-dialing DataNodes for every block RPC.
	if conn, ok := c.dnConns[addr]; ok {
		return conn, nil
	}
	conn, err := grpc.NewClient(addr, c.dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dial datanode %q: %w", addr, err)
	}
	c.dnConns[addr] = conn
	return conn, nil
}

func pickReplicaAddr(replicas []*godfsv1.ReplicaLocation) (string, error) {
	for _, r := range replicas {
		if r.GetRpcAddress() != "" {
			return r.GetRpcAddress(), nil
		}
	}
	return "", fmt.Errorf("no datanode replica address in response")
}

// Mkdir creates a new directory.
func (c *FileSystemClient) Mkdir(ctx context.Context, path string) error {
	_, err := c.nn.Mkdir(ctx, &godfsv1.MkdirRequest{Path: path})
	return grpcutil.StatusToDomain(err)
}

// CreateFile creates a new file that can be written to.
func (c *FileSystemClient) CreateFile(ctx context.Context, path string, replication int) error {
	_, err := c.nn.CreateFile(ctx, &godfsv1.CreateFileRequest{Path: path, Replication: int32(replication)})
	return grpcutil.StatusToDomain(err)
}

// WriteBlock allocates a block on the NameNode, streams bytes to the selected
// DataNode, then updates metadata (size + checksum).
func (c *FileSystemClient) WriteBlock(ctx context.Context, filePath string, data []byte) (string, error) {
	if len(data) == 0 {
		return "", fmt.Errorf("cannot write empty block")
	}

	alloc, err := c.nn.AllocateBlock(ctx, &godfsv1.AllocateBlockRequest{FilePath: filePath})
	if err != nil {
		return "", fmt.Errorf("allocate block: %w", grpcutil.StatusToDomain(err))
	}
	blockID := alloc.GetBlockId()

	// Phase 3: allocate returns replica locations; choose the first client-routable RPC endpoint.
	addr, err := pickReplicaAddr(alloc.GetReplicas())
	if err != nil {
		return "", fmt.Errorf("allocate block: %w", err)
	}

	dconn, err := c.dataNodeConn(addr)
	if err != nil {
		return "", err
	}
	dn := godfsv1.NewDataNodeClient(dconn)

	// WriteBlock is client-streaming: the first message carries block id, the rest are data chunks.
	stream, err := dn.WriteBlock(ctx)
	if err != nil {
		return "", fmt.Errorf("write block stream: %w", grpcutil.StatusToDomain(err))
	}
	if err := stream.Send(&godfsv1.WriteBlockChunk{BlockId: blockID}); err != nil {
		return "", fmt.Errorf("write block header: %w", grpcutil.StatusToDomain(err))
	}
	chunkSize := 64 * 1024
	for i := 0; i < len(data); i += chunkSize {
		end := i + chunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&godfsv1.WriteBlockChunk{Data: data[i:end]}); err != nil {
			return "", fmt.Errorf("write block data: %w", grpcutil.StatusToDomain(err))
		}
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return "", fmt.Errorf("write block finish: %w", grpcutil.StatusToDomain(err))
	}

	checksum := fmt.Sprintf("%x", sha256.Sum256(data))
	_, err = c.nn.UpdateBlock(ctx, &godfsv1.UpdateBlockRequest{
		FilePath: filePath,
		BlockId:  blockID,
		Size:     int64(len(data)),
		Checksum: checksum,
	})
	if err != nil {
		return "", fmt.Errorf("update block metadata: %w", grpcutil.StatusToDomain(err))
	}

	return blockID, nil
}

// CompleteFile transitions the file to an immutable state in NameNode metadata.
func (c *FileSystemClient) CompleteFile(ctx context.Context, path string) error {
	_, err := c.nn.CompleteFile(ctx, &godfsv1.CompleteFileRequest{Path: path})
	return grpcutil.StatusToDomain(err)
}

// ReadFile reads the entire contents of a completed file.
//
// Implementation notes:
// - NameNode returns blocks in their stored order.
// - We fetch each block via DataNode.ReadBlock and append the streamed chunks.
func (c *FileSystemClient) ReadFile(ctx context.Context, path string) ([]byte, error) {
	resp, err := c.nn.GetBlockLocations(ctx, &godfsv1.GetBlockLocationsRequest{Path: path})
	if err != nil {
		return nil, fmt.Errorf("get block locations: %w", grpcutil.StatusToDomain(err))
	}

	var result []byte
	for _, b := range resp.GetBlocks() {
		addr, err := pickReplicaAddr(b.GetReplicas())
		if err != nil {
			return nil, fmt.Errorf("block %s: %w", b.GetBlockId(), err)
		}
		dconn, err := c.dataNodeConn(addr)
		if err != nil {
			return nil, err
		}
		dn := godfsv1.NewDataNodeClient(dconn)
		rstream, err := dn.ReadBlock(ctx, &godfsv1.ReadBlockRequest{
			BlockId: b.GetBlockId(),
			Offset:  0,
			Length:  0,
		})
		if err != nil {
			return nil, fmt.Errorf("read block %s: %w", b.GetBlockId(), grpcutil.StatusToDomain(err))
		}
		var blockData []byte
		for {
			chunk, rerr := rstream.Recv()
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				return nil, fmt.Errorf("read block %s: %w", b.GetBlockId(), grpcutil.StatusToDomain(rerr))
			}
			blockData = append(blockData, chunk.GetData()...)
		}
		result = append(result, blockData...)
	}

	return result, nil
}

// DeleteFile removes file metadata (control plane) and then best-effort deletes
// the referenced blocks from DataNodes (data plane).
//
// Phase 3 doesn't attempt to guarantee cleanup if DataNodes are unavailable.
func (c *FileSystemClient) DeleteFile(ctx context.Context, path string) error {
	resp, err := c.nn.GetBlockLocations(ctx, &godfsv1.GetBlockLocationsRequest{Path: path})
	var blocks []*godfsv1.BlockLocation
	if err == nil {
		blocks = resp.GetBlocks()
	} else if dom := grpcutil.StatusToDomain(err); !isNotFoundOrNotComplete(dom) {
		return fmt.Errorf("get blocks for delete: %w", dom)
	}

	for _, b := range blocks {
		addr, perr := pickReplicaAddr(b.GetReplicas())
		if perr != nil {
			continue
		}
		dconn, derr := c.dataNodeConn(addr)
		if derr != nil {
			continue
		}
		dn := godfsv1.NewDataNodeClient(dconn)
		_, _ = dn.DeleteBlock(ctx, &godfsv1.DeleteBlockRequest{BlockId: b.GetBlockId()})
	}

	_, err = c.nn.DeletePath(ctx, &godfsv1.DeletePathRequest{Path: path})
	return grpcutil.StatusToDomain(err)
}

func isNotFoundOrNotComplete(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, metadata.ErrNotFound) || errors.Is(err, metadata.ErrFileNotOpen)
}

// GetFileInfo returns metadata about a file or directory.
func (c *FileSystemClient) GetFileInfo(ctx context.Context, path string) (*metadata.FileInfo, error) {
	resp, err := c.nn.GetFileInfo(ctx, &godfsv1.GetFileInfoRequest{Path: path})
	if err != nil {
		return nil, grpcutil.StatusToDomain(err)
	}
	return fileInfoFromProto(resp.GetInfo()), nil
}

// ListDir lists the contents of a directory.
func (c *FileSystemClient) ListDir(ctx context.Context, path string) ([]metadata.DirEntry, error) {
	resp, err := c.nn.ListDir(ctx, &godfsv1.ListDirRequest{Path: path})
	if err != nil {
		return nil, grpcutil.StatusToDomain(err)
	}
	out := make([]metadata.DirEntry, 0, len(resp.GetEntries()))
	for _, e := range resp.GetEntries() {
		out = append(out, metadata.DirEntry{Name: e.GetName(), IsDir: e.GetIsDir()})
	}
	return out, nil
}

func fileInfoFromProto(p *godfsv1.FileInfo) *metadata.FileInfo {
	if p == nil {
		return nil
	}
	return &metadata.FileInfo{
		Path:        p.GetPath(),
		IsDir:       p.GetIsDir(),
		Size:        p.GetSize(),
		Replication: int(p.GetReplication()),
		State:       fileStateFromProto(p.GetState()),
		BlockIDs:    append([]string(nil), p.GetBlockIds()...),
		CreatedAt:   unixNanoToTime(p.GetCreatedAtUnixNano()),
		ModifiedAt:  unixNanoToTime(p.GetModifiedAtUnixNano()),
	}
}

func unixNanoToTime(n int64) time.Time {
	if n <= 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

func fileStateFromProto(s godfsv1.FileState) metadata.FileState {
	switch s {
	case godfsv1.FileState_FILE_STATE_UNDER_CONSTRUCTION:
		return metadata.FileUnderConstruction
	case godfsv1.FileState_FILE_STATE_COMPLETE:
		return metadata.FileComplete
	default:
		return metadata.FileUnderConstruction
	}
}
