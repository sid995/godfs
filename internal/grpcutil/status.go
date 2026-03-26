package grpcutil

import (
	"errors"
	"sync"

	"github.com/sid995/godfs/internal/block"
	"github.com/sid995/godfs/internal/namenode/metadata"
	"github.com/sid995/godfs/internal/namenode/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorToStatus maps domain errors (from `internal/block` and `internal/namenode/metadata`)
// to gRPC status errors.
//
// Why we use stable sentinel messages:
//   - On the client side we sometimes want to convert a gRPC error back into a
//     domain sentinel error for `errors.Is(...)` matching.
//   - gRPC status errors carry a machine-readable `codes.Code`, but our tests
//     currently match on the domain sentinel value, which is keyed by message.
//   - Therefore we emit the *sentinel error string* as the gRPC status message
//     to keep the mapping deterministic.
func ErrorToStatus(err error) error {
	if err == nil {
		return nil
	}
	code := codes.Internal
	msg := sentinelMessage(err)

	switch {
	case errors.Is(err, metadata.ErrNotFound),
		errors.Is(err, metadata.ErrParentNotFound),
		errors.Is(err, block.ErrBlockNotFound):
		code = codes.NotFound
	case errors.Is(err, metadata.ErrAlreadyExists),
		errors.Is(err, block.ErrBlockExists):
		code = codes.AlreadyExists
	case errors.Is(err, metadata.ErrInvalidPath),
		errors.Is(err, block.ErrInvalidBlockID):
		code = codes.InvalidArgument
	case errors.Is(err, metadata.ErrNotDirectory),
		errors.Is(err, metadata.ErrNotFile),
		errors.Is(err, metadata.ErrFileNotOpen),
		errors.Is(err, metadata.ErrFileComplete),
		errors.Is(err, metadata.ErrDirNotEmpty),
		errors.Is(err, service.ErrNoDataNodeRegistered):
		code = codes.FailedPrecondition
	default:
		return status.Error(codes.Internal, err.Error())
	}

	return status.Error(code, msg)
}

func sentinelMessage(err error) string {
	for _, target := range sentinelOrder {
		if errors.Is(err, target) {
			return target.Error()
		}
	}
	return err.Error()
}

var sentinelOrder = []error{
	metadata.ErrNotFound,
	metadata.ErrParentNotFound,
	metadata.ErrAlreadyExists,
	metadata.ErrNotDirectory,
	metadata.ErrNotFile,
	metadata.ErrFileNotOpen,
	metadata.ErrFileComplete,
	metadata.ErrDirNotEmpty,
	metadata.ErrInvalidPath,
	block.ErrBlockNotFound,
	block.ErrBlockExists,
	block.ErrInvalidBlockID,
	service.ErrNoDataNodeRegistered,
}

var (
	onceMsgMap sync.Once
	msgToErr   map[string]error
)

func messageToErrorMap() map[string]error {
	onceMsgMap.Do(func() {
		msgToErr = make(map[string]error)
		for _, e := range sentinelOrder {
			msgToErr[e.Error()] = e
		}
	})
	return msgToErr
}

// StatusToDomain attempts to map a gRPC status error back to the best matching
// domain sentinel error.
//
// Note: This mapping is intentionally conservative; if we can't find a matching
// sentinel based on the status message, we return the original error.
func StatusToDomain(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if e, ok := messageToErrorMap()[st.Message()]; ok {
		return e
	}
	return err
}
