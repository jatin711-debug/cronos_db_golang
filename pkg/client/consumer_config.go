package client

import (
	"context"
	"fmt"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// AckMode controls whether acknowledgements are sent automatically or manually.
type AckMode string

const (
	// AckModeAuto acks successful handler returns without an explicit Ack call.
	AckModeAuto AckMode = "auto"
	// AckModeManual requires the handler to call Delivery.Ack* methods.
	AckModeManual AckMode = "manual"
)

// CommitStrategy controls whether ack RPCs are flushed asynchronously or synchronously.
type CommitStrategy string

const (
	// CommitStrategyAsync batches acks and flushes in the background.
	CommitStrategyAsync CommitStrategy = "async"
	// CommitStrategySync makes Delivery.Ack, AckSuccess and AckFailure return
	// the server's answer: nil once it recorded the acknowledgement, otherwise
	// its refusal, or an error when the stream ended or the context expired.
	CommitStrategySync CommitStrategy = "sync"
)

// Assignment carries consumer assignment details for callback hooks.
type Assignment struct {
	// Topic is the subscribed topic.
	Topic string
	// ConsumerGroup is the consumer group ID.
	ConsumerGroup string
	// PartitionID is the partition this subscription is consuming.
	PartitionID int32
	// SubscriptionID is the client-generated or server-visible subscription identifier.
	SubscriptionID string
	// NodeAddress is the gRPC address of the node serving the stream.
	NodeAddress string
}

// OffsetCheckpointStore persists a consumer group's progress on a partition for
// resume across process restarts. The consumer saves only the completion floor
// that the server reports in its answer to a successful acknowledgement: every
// offset below it is complete. It does not save the offset after the last
// acknowledged delivery, because events are delivered in schedule order, not
// offset order.
type OffsetCheckpointStore interface {
	// LoadOffset returns the last saved floor, or a negative value (the
	// consumer treats any negative value as "no checkpoint") when missing.
	LoadOffset(ctx context.Context, consumerGroup string, topic string, partitionID int32) (int64, error)
	// SaveOffset records the completion floor. The parameter is named
	// nextOffset for compatibility. The consumer calls it only with values >= 0.
	SaveOffset(ctx context.Context, consumerGroup string, topic string, partitionID int32, nextOffset int64) error
}

// Delivery wraps a server delivery payload for handler processing and ack control.
type Delivery struct {
	// Event is the single event when the server did not batch deliveries.
	Event *types.Event
	// Batch is a multi-event delivery payload when the server batches.
	Batch []*types.Event
	// DeliveryID is the server-assigned ID required for Ack RPCs.
	DeliveryID string
	// Attempt is the 1-based delivery attempt count from the server.
	Attempt int32

	acker *deliveryAcker // internal ack sender bound to this subscription stream
}

// LastOffset returns the offset of the last event in this delivery payload, or
// -1 when it holds none. That is the highest offset unless the batch is out of
// offset order, as servers up to v0.6.0 could send it.
func (d Delivery) LastOffset() int64 {
	if len(d.Batch) > 0 {
		return d.Batch[len(d.Batch)-1].GetOffset()
	}
	if d.Event != nil {
		return d.Event.GetOffset()
	}
	return -1
}

// highestOffset returns the highest event offset in this delivery payload, or -1 if empty.
func (d Delivery) highestOffset() int64 {
	highest := int64(-1)
	for _, ev := range d.Batch {
		if ev != nil && ev.GetOffset() > highest {
			highest = ev.GetOffset()
		}
	}
	if d.Event != nil && d.Event.GetOffset() > highest {
		highest = d.Event.GetOffset()
	}
	return highest
}

// AckSuccess commits successful processing for this delivery.
func (d Delivery) AckSuccess(ctx context.Context) error {
	return d.Ack(ctx, true, d.highestOffset()+1, nil)
}

// AckFailure marks this delivery failed for retry/dead-letter handling.
func (d Delivery) AckFailure(ctx context.Context, processingErr error) error {
	return d.Ack(ctx, false, d.highestOffset()+1, processingErr)
}

// Ack sends an acknowledgement for this delivery. A delivery is acknowledged
// once: later calls return the result of the first. For success, nextOffset
// must be the highest offset of the delivered events plus one; the server
// refuses any other value (AckSuccess passes it). A failure acknowledgement's
// nextOffset is not checked. With the default asynchronous CommitStrategy the
// call returns once the acknowledgement is queued and a refusal is reported
// only to an ErrorHook; with CommitStrategySync it returns the server's answer.
func (d Delivery) Ack(ctx context.Context, success bool, nextOffset int64, processingErr error) error {
	if d.acker == nil {
		return fmt.Errorf("delivery ack is unavailable")
	}
	ack := &types.AckRequest{
		DeliveryId: d.DeliveryID,
		Success:    success,
		NextOffset: nextOffset,
	}
	if processingErr != nil {
		ack.Error = processingErr.Error()
	}
	return d.acker.send(ctx, ack)
}

// Decode decodes a single-event delivery payload using the provided codec.
func (d Delivery) Decode(codec Codec, out any) error {
	if d.Event == nil {
		return fmt.Errorf("decode requires a single event delivery")
	}
	return DecodePayload(codec, d.Event.GetPayload(), out)
}

// MessageHandler is invoked by the consumer for each delivery.
type MessageHandler func(context.Context, Delivery) error

// ConsumerConfig controls consumer stream lifecycle, ack behavior, and reconnect policy.
type ConsumerConfig struct {
	// Topic is the topic to subscribe to (required).
	Topic string
	// ConsumerGroup is the consumer group ID used for offset tracking (required).
	ConsumerGroup string
	// SubscriptionID optionally labels this subscription; empty lets the client
	// generate one that no other process uses. Two consumers of one group must
	// not share an ID. The server sees it with a suffix that changes on every
	// connection, so that a connection the server has not yet noticed is gone
	// cannot stand in the way of the one that replaces it.
	SubscriptionID string

	// PartitionID pins the subscription to one partition. -1 consumes every
	// partition of the cluster, one stream per partition: publishes are spread
	// over partitions by message ID or partition key, so a single partition only
	// carries part of a topic. The handler then runs concurrently across
	// partitions and must be safe for concurrent use.
	PartitionID int32
	// StartOffset is the lowest log offset from which the server redelivers
	// retained, unacknowledged events when the subscription opens. -1 (the
	// default) uses the group's committed offset, or the start of the retained
	// log for a new group. A value above the committed offset skips the events
	// below it; a lower one has no effect. Use Replay to read older events
	// again.
	StartOffset int64

	// MaxBufferSize is how many deliveries the server may have unacknowledged
	// at once on this subscription (its credit limit; the server caps it at
	// 50000). It must be positive.
	MaxBufferSize int32
	// WorkerConcurrency is how many handler goroutines process deliveries concurrently.
	WorkerConcurrency int

	// AutoAck is kept for backward compatibility. Prefer AckMode. It counts
	// only while AckMode is empty: true, as DefaultConsumerConfig sets it,
	// means AckModeAuto and false means AckModeManual.
	AutoAck bool
	// AckMode selects automatic vs manual acknowledgements. Empty follows
	// AutoAck; any other value overrides it.
	AckMode AckMode

	// AckQueueSize is the capacity of the outbound ack queue.
	AckQueueSize int
	// AckBatchSize is the max acks coalesced per flush when using async commits.
	AckBatchSize int
	// AckFlushInterval is the max time between async ack flushes.
	AckFlushInterval time.Duration
	// CommitStrategy selects async batching vs sync ack RPCs.
	CommitStrategy CommitStrategy
	// CheckpointStore optionally persists the group's completion floor on each
	// partition, as the server reports it in its answers to successful
	// acknowledgements: every offset below it is complete (nil disables local
	// checkpoints).
	CheckpointStore OffsetCheckpointStore
	// ResumeCheckpoint loads StartOffset from CheckpointStore when true, a
	// checkpoint exists and StartOffset is negative. With PartitionID -1 every
	// partition resumes from its own checkpoint. It does not apply when the
	// client knows neither the partitions nor Config.PartitionCount and lets
	// the server choose one.
	ResumeCheckpoint bool
	// MaxPayloadBytes skips deliveries whose payload is larger than this
	// without calling the handler; with AckModeAuto they are acknowledged as
	// failed, so the server retries them and finally dead-letters them.
	// 0 uses the client's MaxRecvMsgSize.
	MaxPayloadBytes int
	// PreferredCodec has no effect.
	//
	// Deprecated: pass the codec to Delivery.Decode or DecodePayload instead.
	PreferredCodec Codec

	// NodeAddress optionally pins the initial subscribe attempt to a specific node.
	NodeAddress string

	// ReconnectBackoff is the initial delay between subscribe reconnect attempts.
	ReconnectBackoff time.Duration
	// MaxReconnectBackoff caps exponential reconnect backoff.
	MaxReconnectBackoff time.Duration
	// ReconnectJitter is the fractional jitter applied to reconnect delays (e.g. 0.2 = ±20%).
	ReconnectJitter float64
	// MaxReconnectAttempts limits how many rounds of reconnecting may fail in
	// a row (0 = unlimited until context cancel). A subscription that has
	// received a delivery starts counting again. A subscription the server
	// refuses (a group name longer than 255 bytes, or a partition that holds
	// too many groups, for example) is retried like a lost connection, and the
	// refusal reaches OnReconnect; without a limit, Subscribe does not return.
	MaxReconnectAttempts int

	// HeartbeatInterval is how often optional OnHeartbeat callbacks fire while connected.
	HeartbeatInterval time.Duration
	// OnJoin is called once the server has accepted the subscription: with the
	// first delivery, before its handler, or when the subscription is still
	// open after a moment and the node answers another request. A subscription
	// the server refuses, for example because the node does not lead the
	// partition, or whose node does not answer, is reported to OnReconnect
	// only. The On callbacks of a subscription may run on different goroutines.
	OnJoin func(context.Context, Assignment)
	// OnLeave is called when a subscription that OnJoin was called for ends, for
	// whatever reason.
	OnLeave func(context.Context, Assignment)
	// OnHeartbeat is called every HeartbeatInterval while an accepted
	// subscription is open.
	OnHeartbeat func(context.Context, Assignment)
	// OnAssigned is called when a partition is assigned: right after OnJoin, or
	// with the first delivery when the server chooses the partition.
	OnAssigned func(context.Context, Assignment)
	// OnRevoked is called when a subscription that OnAssigned was called for
	// ends (e.g. before a reconnect).
	OnRevoked func(context.Context, Assignment)
	// OnReconnect is called before each reconnect attempt with attempt number and last error.
	OnReconnect func(context.Context, int, error)
}

// DefaultConsumerConfig returns safe consumer defaults. Deliveries are
// acknowledged automatically unless the caller sets AckMode to AckModeManual or
// AutoAck to false.
func DefaultConsumerConfig(topic, consumerGroup string) ConsumerConfig {
	return ConsumerConfig{
		Topic:                topic,
		ConsumerGroup:        consumerGroup,
		PartitionID:          -1,
		StartOffset:          -1,
		MaxBufferSize:        1024,
		WorkerConcurrency:    1,
		AutoAck:              true,
		AckQueueSize:         4096,
		AckBatchSize:         64,
		AckFlushInterval:     50 * time.Millisecond,
		CommitStrategy:       CommitStrategyAsync,
		ResumeCheckpoint:     true,
		PreferredCodec:       JSONCodec{},
		ReconnectBackoff:     1 * time.Second,
		MaxReconnectBackoff:  15 * time.Second,
		ReconnectJitter:      0.2,
		MaxReconnectAttempts: 0,
		HeartbeatInterval:    3 * time.Second,
	}
}

func (c ConsumerConfig) withDefaults() ConsumerConfig {
	out := c
	// PartitionID and StartOffset keep their zero values: both are valid.
	if out.MaxBufferSize == 0 {
		out.MaxBufferSize = 1024
	}
	if out.WorkerConcurrency == 0 {
		out.WorkerConcurrency = 1
	}
	if out.AckQueueSize == 0 {
		out.AckQueueSize = 4096
	}
	if out.AckBatchSize == 0 {
		out.AckBatchSize = 64
	}
	if out.AckFlushInterval == 0 {
		out.AckFlushInterval = 50 * time.Millisecond
	}
	if out.MaxReconnectBackoff == 0 {
		out.MaxReconnectBackoff = 15 * time.Second
	}
	if out.ReconnectBackoff == 0 {
		if out.MaxReconnectBackoff > 0 && out.MaxReconnectBackoff < time.Second {
			out.ReconnectBackoff = out.MaxReconnectBackoff
		} else {
			out.ReconnectBackoff = 1 * time.Second
		}
	}
	if out.HeartbeatInterval == 0 {
		out.HeartbeatInterval = 3 * time.Second
	}
	if out.SubscriptionID == "" {
		out.SubscriptionID = fmt.Sprintf("client-%s-%d", clientInstance, subscriptionCounter.Add(1))
	}
	if out.AckMode == "" {
		if c.AutoAck {
			out.AckMode = AckModeAuto
		} else {
			out.AckMode = AckModeManual
		}
	}
	if out.CommitStrategy == "" {
		out.CommitStrategy = CommitStrategyAsync
	}
	if out.PreferredCodec == nil {
		out.PreferredCodec = JSONCodec{}
	}
	return out
}

// Validate checks that required consumer settings are present and positive where required.
func (c ConsumerConfig) Validate() error {
	if c.Topic == "" {
		return fmt.Errorf("topic is required")
	}
	if c.ConsumerGroup == "" {
		return fmt.Errorf("consumer_group is required")
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("worker_concurrency must be > 0")
	}
	if c.MaxBufferSize <= 0 {
		return fmt.Errorf("max_buffer_size must be > 0")
	}
	switch c.AckMode {
	case AckModeAuto, AckModeManual, "":
	default:
		return fmt.Errorf("ack_mode must be one of: %s, %s", AckModeAuto, AckModeManual)
	}
	switch c.CommitStrategy {
	case CommitStrategyAsync, CommitStrategySync:
	default:
		return fmt.Errorf("commit_strategy must be one of: %s, %s", CommitStrategyAsync, CommitStrategySync)
	}
	if c.AckBatchSize <= 0 {
		return fmt.Errorf("ack_batch_size must be > 0")
	}
	if c.AckFlushInterval <= 0 {
		return fmt.Errorf("ack_flush_interval must be > 0")
	}
	if c.AckQueueSize <= 0 {
		return fmt.Errorf("ack_queue_size must be > 0")
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("heartbeat_interval must be > 0")
	}
	if c.ReconnectBackoff <= 0 {
		return fmt.Errorf("reconnect_backoff must be > 0")
	}
	if c.MaxReconnectBackoff <= 0 {
		return fmt.Errorf("max_reconnect_backoff must be > 0")
	}
	if c.ReconnectBackoff > c.MaxReconnectBackoff {
		return fmt.Errorf("reconnect_backoff must be <= max_reconnect_backoff")
	}
	if c.ReconnectJitter < 0 || c.ReconnectJitter > 1 {
		return fmt.Errorf("reconnect_jitter must be between 0 and 1")
	}
	return nil
}
