package client

import (
	"context"
	"fmt"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/errs"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Capability identifies an optional server feature probed at runtime.
type Capability string

const (
	// CapabilityMetadataAPI indicates PartitionService.ListPartitions (or equivalent) is available.
	CapabilityMetadataAPI Capability = "metadata_api"
	// CapabilityReplayAPI indicates EventService.Replay is available.
	CapabilityReplayAPI Capability = "replay_api"
	// CapabilitySubscribe indicates EventService.Subscribe is available.
	CapabilitySubscribe Capability = "subscribe_api"
	// CapabilityAck indicates EventService.Ack is available.
	CapabilityAck Capability = "ack_api"
)

// Capabilities reports which optional server APIs were detected.
type Capabilities struct {
	// MetadataAPI is true when partition metadata listing is implemented.
	MetadataAPI bool
	// ReplayAPI is true when historical replay is implemented.
	ReplayAPI bool
	// Subscribe is true when the bidi subscribe stream is implemented.
	Subscribe bool
	// Ack is true when the ack stream is implemented.
	Ack bool
}

// Supports reports if a capability is available.
func (c Capabilities) Supports(capability Capability) bool {
	switch capability {
	case CapabilityMetadataAPI:
		return c.MetadataAPI
	case CapabilityReplayAPI:
		return c.ReplayAPI
	case CapabilitySubscribe:
		return c.Subscribe
	case CapabilityAck:
		return c.Ack
	default:
		return false
	}
}

// DetectCapabilities probes server APIs and returns compatibility signals. It
// asks one node, and the next one when that does not answer. When none does it
// returns an error of kind ErrorKindUnavailable, or ErrorKindTimeout if the
// last one took too long.
func (c *Client) DetectCapabilities(ctx context.Context) (Capabilities, error) {
	lastErr := fmt.Errorf("no node addresses available")
	for _, addr := range c.metadata.CandidateAddresses(-1) {
		caps, err := c.probeNode(ctx, addr)
		if err == nil {
			return caps, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	kind := ErrorKindUnavailable
	if errs.IsTimeout(lastErr) || ctx.Err() != nil {
		kind = ErrorKindTimeout
	}
	return Capabilities{}, wrapError("client.capabilities", kind, lastErr)
}

// probeNode finds out what the node at addr supports. It returns an error when
// the node does not answer.
func (c *Client) probeNode(ctx context.Context, addr string) (Capabilities, error) {
	var caps Capabilities
	partitionClient, err := c.partitionClientForAddress(ctx, addr)
	if err != nil {
		return caps, err
	}
	reqCtx, cancel := c.requestContext(ctx)
	start := time.Now()
	resp, err := partitionClient.ListPartitions(reqCtx, &types.ListPartitionsRequest{})
	cancel()
	c.observeRequest("partition.list", addr, start, err)
	if !answered(err) {
		return caps, err
	}
	caps.MetadataAPI = !isUnimplemented(err)

	eventClient, err := c.eventClientForAddress(ctx, addr)
	if err != nil {
		return caps, err
	}
	// Any partition will do. The node may refuse to replay it, which takes the
	// method too.
	info := &types.PartitionInfo{}
	if partitions := resp.GetPartitions(); len(partitions) > 0 {
		info = partitions[0]
	}
	// Opening a stream never round-trips, so a nil open error does NOT prove
	// the server implements the method — Unimplemented surfaces only on the first
	// Send/Recv. Probe with an actual round-trip: CloseSend, then Recv, and treat
	// codes.Unimplemented as "not supported". Any other answer (EOF, a real
	// response, or an unrelated error) means the method exists.
	for _, probe := range []struct {
		op        string
		supported *bool
		open      func(context.Context) (recv func() error, err error)
	}{
		{"event.replay", &caps.ReplayAPI, func(ctx context.Context) (func() error, error) {
			stream, err := eventClient.Replay(ctx, &types.ReplayRequest{Topic: info.GetTopic(), PartitionId: info.GetPartitionId(), Count: 1})
			if err != nil {
				return nil, err
			}
			return receiveError(stream.Recv), nil
		}},
		{"event.subscribe", &caps.Subscribe, func(ctx context.Context) (func() error, error) {
			stream, err := eventClient.Subscribe(ctx)
			if err != nil {
				return nil, err
			}
			_ = stream.CloseSend()
			return receiveError(stream.Recv), nil
		}},
		{"event.ack", &caps.Ack, func(ctx context.Context) (func() error, error) {
			stream, err := eventClient.Ack(ctx)
			if err != nil {
				return nil, err
			}
			_ = stream.CloseSend()
			return receiveError(stream.Recv), nil
		}},
	} {
		probeCtx, cancel := c.requestContext(ctx)
		start := time.Now()
		recv, err := probe.open(probeCtx)
		c.observeRequest(probe.op+".open", addr, start, err)
		if err == nil {
			err = recv()
		}
		cancel()
		if !answered(err) {
			return caps, err
		}
		*probe.supported = !isUnimplemented(err)
	}
	return caps, nil
}

// receiveError turns recv into a function that returns only its error.
func receiveError[T any](recv func() (T, error)) func() error {
	return func() error {
		_, err := recv()
		return err
	}
}

// answered reports whether err, which a request to a node ended with, is an
// answer of that node and not the lack of one.
func answered(err error) bool {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled:
		return false
	case codes.Unavailable:
		// A node that does not lead a partition may put it this way.
		return errs.IsLeaderRelated(err)
	}
	return true
}

// isUnimplemented reports whether err is a gRPC Unimplemented status, indicating
// the server does not implement the probed method.
func isUnimplemented(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unimplemented
}

// RequireCapabilities validates server support and returns graceful fallback errors.
func (c *Client) RequireCapabilities(ctx context.Context, required ...Capability) error {
	caps, err := c.DetectCapabilities(ctx)
	if err != nil {
		return err
	}
	for _, capability := range required {
		if caps.Supports(capability) {
			continue
		}
		return wrapError("client.capabilities", ErrorKindValidation, fmt.Errorf("server does not support required capability: %s", capability))
	}
	return nil
}
