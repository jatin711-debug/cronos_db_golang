package client

import (
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"maps"
	"strconv"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/circuitbreaker"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/hedging"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/retry"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// Message is a single producer payload submitted via Send / SendAsync / SendBatch.
// Prefer Payload for raw bytes, or Value+Codec for structured encoding.
type Message struct {
	// MessageID is the idempotency key; the server refuses a second publish of
	// the same ID on the same topic within its dedup TTL. When empty and
	// AutoMessageID is true, the producer derives one ("auto-" and a hash) from
	// the topic, PartitionKey, schedule time and payload, so identical messages
	// get the same ID. The server limits an ID to 128 bytes.
	MessageID string
	// Topic is the destination topic name (required).
	Topic string
	// Payload is the raw event body. Used when non-empty; otherwise Value is encoded via Codec.
	Payload []byte
	// Value is an optional structured value encoded with Codec when Payload is empty.
	Value any
	// Codec serializes Value; defaults to ProducerConfig.Codec when nil.
	Codec Codec

	// ScheduleTS is the trigger time as Unix milliseconds. When zero, ScheduleAt is used.
	ScheduleTS int64
	// ScheduleAt is an alternative to ScheduleTS; converted to Unix ms when ScheduleTS is zero.
	ScheduleAt time.Time

	// Meta is optional event metadata key/value pairs sent to the server.
	Meta map[string]string
	// PartitionKey is hashed by the server to select a partition; empty uses MessageID.
	PartitionKey string
	// PartitionID selects the client route when non-nil. It must match the
	// server's hash of PartitionKey (or MessageID when PartitionKey is empty).
	PartitionID *int32

	// AllowDuplicate permits republishing an existing message_id (server-side testing / overrides).
	AllowDuplicate bool
}

// SendResult contains publish result metadata for a successfully accepted message.
type SendResult struct {
	// MessageID is the message identifier that was published (generated or caller-supplied).
	MessageID string
	// Topic is the topic the message was published to.
	Topic string
	// PartitionID is the partition that accepted the write.
	PartitionID int32
	// Offset is the durable log offset assigned by the server. It is -1 when
	// the event is stored but the server did not say where: it had stored it
	// for an earlier request of the same Send whose answer was lost, and called
	// the next one a duplicate.
	Offset int64
	// Term, with Offset, fences an event reference against log offset reuse.
	// For SendBatch results it is set only with ProducerConfig.ReturnReferences.
	Term int64
	// ScheduleTS is the effective schedule timestamp (Unix ms) after server processing.
	ScheduleTS int64
	// NodeAddress is the gRPC address of the node that handled the publish.
	NodeAddress string
	// LeaderID is the leader node ID when known from routing metadata.
	LeaderID string
}

// Reference returns the event reference for GetEventState, CancelEvent and
// RescheduleEvent. Store it with your record of the event. A SendBatch result
// has a complete reference only with ProducerConfig.ReturnReferences. The
// reference of a result whose Offset is -1 is incomplete, and those calls
// refuse it.
func (r *SendResult) Reference() EventReference {
	return EventReference{Topic: r.Topic, PartitionID: r.PartitionID, Offset: r.Offset, Term: r.Term, MessageID: r.MessageID}
}

// BatchSendResult aggregates outcomes from a multi-message SendBatch call.
type BatchSendResult struct {
	// Results holds an entry for every message of a partition group that a node
	// answered, whether or not the event was accepted, so it is not a list of
	// successes: check ErrorCount and DuplicateCount. Offset is set only when
	// every message of its group was accepted, or, with ReturnReferences, from
	// the event's reference. It is -1 for a group that an earlier request of
	// the same SendBatch had stored, as in SendResult. Messages that failed
	// client-side validation or routing have no entry.
	Results []*SendResult
	// PublishedCount is how many events the server accepted as new publishes.
	// It includes a partition's events when the server called all of them
	// duplicates after an earlier request of the same SendBatch had got no
	// answer: that request had stored them.
	PublishedCount int32
	// DuplicateCount is how many events were detected as duplicates.
	DuplicateCount int32
	// ErrorCount is how many events failed on the client or the server:
	// validation (including a schema validation failure), a node at capacity,
	// a tenant quota or publish-rate limit, or a failed write.
	ErrorCount int32
	// Error is the first reason given for an event counted in ErrorCount,
	// by the server or by the client; empty when ErrorCount is zero.
	Error string
}

// noteError keeps the first reason an event of the batch failed.
func (r *BatchSendResult) noteError(reason string) {
	if r.Error == "" {
		r.Error = reason
	}
}

// DeliveryCallback is invoked for async sends after completion (success or
// error). It runs on one of the AsyncWorkers, which publishes nothing else
// until it returns. It must not call Producer.Close, which waits for the
// callbacks to return and so never does; use a new goroutine for that.
type DeliveryCallback func(*SendResult, error)

// Partitioner maps a partition key to a partition ID given the current partition count.
type Partitioner interface {
	// Partition returns the partition ID for key, or an error if partitionCount is invalid.
	Partition(key string, partitionCount int) (int32, error)
}

// defaultPartitioner uses the same FNV-based hash as the server (utils.HashToPartitionID).
type defaultPartitioner struct{}

// Partition implements Partitioner using the server-compatible FNV partition hash.
func (defaultPartitioner) Partition(key string, partitionCount int) (int32, error) {
	if partitionCount <= 0 {
		return 0, fmt.Errorf("partition count must be > 0")
	}
	return utils.HashToPartitionID(key, partitionCount), nil
}

// ProducerConfig controls producer routing, retries, payload limits, and async queue behavior.
type ProducerConfig struct {
	// Partitioner selects partitions from keys; nil uses the default server-compatible hasher.
	Partitioner Partitioner
	// DefaultAllowDuplicate is applied to messages that do not set AllowDuplicate explicitly.
	DefaultAllowDuplicate bool
	// RetryPolicy governs retries on transient/leader-change errors.
	RetryPolicy RetryPolicy
	// AutoMessageID derives a MessageID when the message leaves it empty. The ID
	// is a hash of the topic, PartitionKey, schedule time and payload, not a
	// random value: publishing the same message twice yields the same ID, and the
	// server refuses the second as a duplicate.
	AutoMessageID bool
	// Codec is the default encoder for Message.Value when Message.Codec is nil.
	Codec Codec
	// MaxPayloadBytes rejects messages whose encoded payload exceeds this size (0 → client MaxSendMsgSize).
	// The server refuses payloads above 4 MiB whatever this is set to.
	MaxPayloadBytes int

	// AsyncQueueSize is the buffered channel capacity for SendAsync requests.
	AsyncQueueSize int
	// AsyncWorkers is the number of goroutines draining the async queue.
	AsyncWorkers int
	// BlockOnQueueFull blocks SendAsync when the queue is full; if false, returns an error.
	BlockOnQueueFull bool
	// MaxInFlight caps concurrent in-flight sync/async publish operations.
	MaxInFlight int
	// MaxQueuedBytes caps total payload bytes waiting in the async queue.
	MaxQueuedBytes int64
	// CircuitBreaker has no effect.
	//
	// Deprecated: configure Config.CircuitBreaker, which the producers of a
	// client share.
	CircuitBreaker CircuitBreakerConfig
	// Hedging optionally issues parallel hedged requests after a delay (see HedgingPolicy).
	Hedging HedgingPolicy
	// ReturnReferences asks the server for each batch event's term, so that
	// SendBatch results give complete event references (SendResult.Reference)
	// for cancel and reschedule. Off by default; single sends always get one.
	ReturnReferences bool
}

// DefaultProducerConfig returns safe producer defaults.
func DefaultProducerConfig() ProducerConfig {
	return ProducerConfig{
		DefaultAllowDuplicate: false,
		RetryPolicy:           retry.DefaultPolicy(),
		AutoMessageID:         true,
		Codec:                 JSONCodec{},
		AsyncQueueSize:        4096,
		AsyncWorkers:          2,
		BlockOnQueueFull:      true,
		MaxInFlight:           1024,
		MaxQueuedBytes:        256 * 1024 * 1024, // 256MB async queue cap
		CircuitBreaker: circuitbreaker.Config{
			FailureThreshold: 0, // disabled by default
			SuccessThreshold: 2,
			Timeout:          5 * time.Second,
		},
		Hedging: hedging.DefaultPolicy(),
	}
}

func validateMessage(msg Message) error {
	if msg.MessageID == "" {
		return fmt.Errorf("message_id is required")
	}
	if msg.Topic == "" {
		return fmt.Errorf("topic is required")
	}
	if len(msg.Payload) == 0 {
		return fmt.Errorf("payload is required")
	}
	if resolveScheduleTS(msg) <= 0 {
		return fmt.Errorf("schedule_ts or schedule_at is required")
	}
	return nil
}

func normalizeMessage(msg Message, cfg ProducerConfig) (Message, error) {
	if msg.Meta == nil {
		msg.Meta = map[string]string{}
	} else {
		msg.Meta = maps.Clone(msg.Meta)
	}

	codec := msg.Codec
	if codec == nil {
		codec = cfg.Codec
	}
	if len(msg.Payload) == 0 && msg.Value != nil {
		payload, codecName, err := encodeWithCodec(codec, msg.Value)
		if err != nil {
			return msg, err
		}
		msg.Payload = payload
		if codecName != "" {
			msg.Meta[MetaCodecNameKey] = codecName
		}
	}
	if cfg.MaxPayloadBytes > 0 && len(msg.Payload) > cfg.MaxPayloadBytes {
		return msg, fmt.Errorf("payload exceeds max_payload_bytes (%d > %d)", len(msg.Payload), cfg.MaxPayloadBytes)
	}
	if msg.MessageID == "" && cfg.AutoMessageID {
		msg.MessageID = deterministicMessageID(msg)
	}
	return msg, nil
}

func deterministicMessageID(msg Message) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(msg.Topic))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(msg.PartitionKey))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strconv.FormatInt(resolveScheduleTS(msg), 10)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(msg.Payload)
	return "auto-" + hex.EncodeToString(h.Sum(nil))
}

func toProtoEvent(msg Message, partitionID int32) *types.Event {
	meta := make(map[string]string, len(msg.Meta)+1)
	for k, v := range msg.Meta {
		meta[k] = v
	}
	if msg.PartitionKey != "" {
		meta["partition_key"] = msg.PartitionKey
	}

	return &types.Event{
		MessageId:   msg.MessageID,
		ScheduleTs:  resolveScheduleTS(msg),
		Payload:     msg.Payload,
		Topic:       msg.Topic,
		Meta:        meta,
		PartitionId: partitionID,
	}
}

func resolveScheduleTS(msg Message) int64 {
	if msg.ScheduleTS > 0 {
		return msg.ScheduleTS
	}
	return msg.ScheduleAt.UnixMilli()
}

func estimateMessageBytes(msg Message) int64 {
	size := int64(len(msg.MessageID) + len(msg.Topic) + len(msg.Payload) + len(msg.PartitionKey) + 16)
	for k, v := range msg.Meta {
		size += int64(len(k) + len(v))
	}
	return size
}
