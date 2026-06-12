package storage

import (
	"context"

	storagev1 "github.com/kaoozhi/micius/gen/storage/v1"
	"github.com/kaoozhi/micius/ingestion/internal/model"
	"google.golang.org/grpc"
)

type StorageClient interface {
	Append(ctx context.Context, points []model.DataPoint) (uint64, error)
	Close() error
}

// TODO: import the generated storage proto package:
// storagev1 "github.com/kaoozhi/micius/gen/storage/v1"
// and the gRPC packages needed for Client below.

// Client wraps the generated storage gRPC client.
//
// TODO:
// - hold the underlying grpc.ClientConn
// - hold storagev1.StorageServiceClient
// - optionally hold metric collectors or a small metrics struct
type Client struct {
	conn *grpc.ClientConn
	stub storagev1.StorageServiceClient
}

// NewClient creates a storage client for the Rust storage engine.
//
// TODO:
// - accept addr and optional grpc.DialOption values
// - default to insecure transport for local development
// - install the otelgrpc unary client interceptor
// - use grpc.NewClient
// - do not rely on blocking dial as readiness
func NewClient(addr string /* TODO: opts ...grpc.DialOption */) (*Client, error) {
	return nil, nil
}

// WaitReady waits until the storage engine is reachable.
//
// TODO:
// - use the provided context as the deadline/cancellation source
// - either poll connection state or issue an empty Append readiness probe
// - return a useful error when the context expires
func (c *Client) WaitReady(ctx context.Context) error {
	return nil
}

// Append converts local model points into proto points and calls StorageService.Append.
//
// TODO:
// - convert []model.DataPoint to []*storagev1.DataPoint
// - preserve metric name, tags, timestamp_ns, and value exactly
// - record request count and duration metrics with method/status labels
// - return the response sequence
// - classify/return gRPC errors unchanged so the buffer can decide retry policy
func (c *Client) Append(ctx context.Context, points []model.DataPoint) (uint64, error) {
	return 0, nil
}

// Close closes the underlying gRPC connection.
//
// TODO:
// - make this safe to call when the connection was never created
// - return the grpc connection close error, if any
func (c *Client) Close() error {
	return nil
}
