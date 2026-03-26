package grpcserver

import (
	"context"

	godfsv1 "github.com/sid995/godfs/internal/gen/godfs/v1"
	"github.com/sid995/godfs/internal/grpcutil"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
)

// Server implements the gRPC `godfs.v1.NameNode` service by delegating all
// domain logic to `internal/namenode/service.NameNodeService`.
//
// This layer is responsible for:
//   - translating protobuf request/response messages into domain-level method
//     calls (and vice versa),
//   - mapping domain sentinel errors to stable gRPC status codes using
//     `internal/grpcutil`,
//   - attaching additional transport-level data (e.g. turning DataNode IDs into
//     client-routable `rpc_address` values).
type Server struct {
	godfsv1.UnimplementedNameNodeServer
	NN *service.NameNodeService
}

// RegisterDataNode implements NameNode.RegisterDataNode.
func (s *Server) RegisterDataNode(ctx context.Context, req *godfsv1.RegisterDataNodeRequest) (*godfsv1.RegisterDataNodeResponse, error) {
	if err := s.NN.RegisterDataNode(ctx, req.GetDatanodeId(), req.GetRpcAddress()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.RegisterDataNodeResponse{}, nil
}

// Mkdir implements NameNode.Mkdir.
func (s *Server) Mkdir(ctx context.Context, req *godfsv1.MkdirRequest) (*godfsv1.MkdirResponse, error) {
	if err := s.NN.Mkdir(ctx, req.GetPath()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.MkdirResponse{}, nil
}

// CreateFile implements NameNode.CreateFile.
func (s *Server) CreateFile(ctx context.Context, req *godfsv1.CreateFileRequest) (*godfsv1.CreateFileResponse, error) {
	if err := s.NN.CreateFile(ctx, req.GetPath(), int(req.GetReplication())); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.CreateFileResponse{}, nil
}

// CompleteFile implements NameNode.CompleteFile.
func (s *Server) CompleteFile(ctx context.Context, req *godfsv1.CompleteFileRequest) (*godfsv1.CompleteFileResponse, error) {
	if err := s.NN.CompleteFile(ctx, req.GetPath()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.CompleteFileResponse{}, nil
}

// DeletePath implements NameNode.DeletePath.
func (s *Server) DeletePath(ctx context.Context, req *godfsv1.DeletePathRequest) (*godfsv1.DeletePathResponse, error) {
	if err := s.NN.DeleteFile(ctx, req.GetPath()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.DeletePathResponse{}, nil
}

// ListDir implements NameNode.ListDir.
func (s *Server) ListDir(ctx context.Context, req *godfsv1.ListDirRequest) (*godfsv1.ListDirResponse, error) {
	entries, err := s.NN.ListDir(ctx, req.GetPath())
	if err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	out := make([]*godfsv1.DirEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, &godfsv1.DirEntry{Name: e.Name, IsDir: e.IsDir})
	}
	return &godfsv1.ListDirResponse{Entries: out}, nil
}

// GetFileInfo implements NameNode.GetFileInfo.
func (s *Server) GetFileInfo(ctx context.Context, req *godfsv1.GetFileInfoRequest) (*godfsv1.GetFileInfoResponse, error) {
	info, err := s.NN.GetFileInfo(ctx, req.GetPath())
	if err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.GetFileInfoResponse{Info: fileInfoToProto(info)}, nil
}

// AllocateBlock implements NameNode.AllocateBlock.
//
// Phase 3 behavior (single DataNode):
//   - NameNodeService requires that at least one DataNode has registered.
//   - The returned replica locations include the client-routable DataNode RPC
//     address so the client can immediately start the data-plane write.
func (s *Server) AllocateBlock(ctx context.Context, req *godfsv1.AllocateBlockRequest) (*godfsv1.AllocateBlockResponse, error) {
	blockID, replicas, err := s.NN.AllocateBlock(ctx, req.GetFilePath())
	if err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	protoReplicas := make([]*godfsv1.ReplicaLocation, 0, len(replicas))
	for _, r := range replicas {
		protoReplicas = append(protoReplicas, &godfsv1.ReplicaLocation{
			DatanodeId: r.DataNodeID,
			RpcAddress: r.RPCAddress,
		})
	}
	return &godfsv1.AllocateBlockResponse{BlockId: blockID, Replicas: protoReplicas}, nil
}

// UpdateBlock implements NameNode.UpdateBlock.
func (s *Server) UpdateBlock(ctx context.Context, req *godfsv1.UpdateBlockRequest) (*godfsv1.UpdateBlockResponse, error) {
	if err := s.NN.UpdateBlock(ctx, req.GetFilePath(), req.GetBlockId(), req.GetSize(), req.GetChecksum()); err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	return &godfsv1.UpdateBlockResponse{}, nil
}

// GetBlockLocations implements NameNode.GetBlockLocations.
//
// It returns block metadata from the underlying NameNodeService and expands
// each `datanode_id` into a `rpc_address` by consulting the in-memory DataNode
// registry maintained by the NameNodeService.
func (s *Server) GetBlockLocations(ctx context.Context, req *godfsv1.GetBlockLocationsRequest) (*godfsv1.GetBlockLocationsResponse, error) {
	blocks, err := s.NN.GetBlockLocations(ctx, req.GetPath())
	if err != nil {
		return nil, grpcutil.ErrorToStatus(err)
	}
	out := make([]*godfsv1.BlockLocation, 0, len(blocks))
	for _, b := range blocks {
		replicas := make([]*godfsv1.ReplicaLocation, 0, len(b.DataNodeIDs))
		for _, dnID := range b.DataNodeIDs {
			addr, ok := s.NN.LookupDataNodeAddr(dnID)
			if !ok {
				replicas = append(replicas, &godfsv1.ReplicaLocation{DatanodeId: dnID, RpcAddress: ""})
				continue
			}
			replicas = append(replicas, &godfsv1.ReplicaLocation{DatanodeId: dnID, RpcAddress: addr})
		}
		out = append(out, &godfsv1.BlockLocation{
			BlockId:  b.BlockID,
			Size:     b.Size,
			Checksum: b.Checksum,
			Replicas: replicas,
		})
	}
	return &godfsv1.GetBlockLocationsResponse{Blocks: out}, nil
}

func fileInfoToProto(f *metadata.FileInfo) *godfsv1.FileInfo {
	if f == nil {
		return nil
	}
	return &godfsv1.FileInfo{
		Path:               f.Path,
		IsDir:              f.IsDir,
		Size:               f.Size,
		Replication:        int32(f.Replication),
		State:              fileStateToProto(f.State),
		BlockIds:           append([]string(nil), f.BlockIDs...),
		CreatedAtUnixNano:  f.CreatedAt.UnixNano(),
		ModifiedAtUnixNano: f.ModifiedAt.UnixNano(),
	}
}

func fileStateToProto(s metadata.FileState) godfsv1.FileState {
	switch s {
	case metadata.FileUnderConstruction:
		return godfsv1.FileState_FILE_STATE_UNDER_CONSTRUCTION
	case metadata.FileComplete:
		return godfsv1.FileState_FILE_STATE_COMPLETE
	default:
		return godfsv1.FileState_FILE_STATE_UNSPECIFIED
	}
}
