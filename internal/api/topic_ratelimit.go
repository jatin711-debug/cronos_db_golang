package api

import (
	"context"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// maxTopicBuckets caps the number of distinct (subject, topic) buckets kept
	// in memory so an authenticated caller sending arbitrary topic names cannot
	// cause unbounded memory growth.
	maxTopicBuckets = 50_000
)

type topicBucketKey struct {
	subject string
	topic   string
}

// TopicRateLimiter provides per-subject, per-topic token bucket rate limiting.
// This prevents one tenant or one topic from saturating the cluster.
type TopicRateLimiter struct {
	mu       sync.RWMutex
	buckets  map[topicBucketKey]*topicBucket
	rate     float64
	capacity float64
	stopCh   chan struct{}
	stopOnce sync.Once
}

type topicBucket struct {
	mu           sync.Mutex
	tokens       float64
	lastRefillTS time.Time
}

// NewTopicRateLimiter creates a topic-level rate limiter.
// rate = events per second per (subject, topic). capacity = burst size.
func NewTopicRateLimiter(rate, capacity float64) *TopicRateLimiter {
	rl := &TopicRateLimiter{
		buckets:  make(map[topicBucketKey]*topicBucket),
		rate:     rate,
		capacity: capacity,
		stopCh:   make(chan struct{}),
	}
	go rl.cleanupLoop()
	return rl
}

// Stop terminates the background cleanup goroutine.
func (rl *TopicRateLimiter) Stop() {
	if rl == nil {
		return
	}
	rl.stopOnce.Do(func() {
		close(rl.stopCh)
	})
}

func (rl *TopicRateLimiter) cleanupLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			rl.cleanup()
		case <-rl.stopCh:
			return
		}
	}
}

func (rl *TopicRateLimiter) cleanup() {
	cutoff := time.Now().Add(-10 * time.Minute)
	rl.mu.Lock()
	defer rl.mu.Unlock()
	for key, b := range rl.buckets {
		b.mu.Lock()
		last := b.lastRefillTS
		b.mu.Unlock()
		if last.Before(cutoff) {
			delete(rl.buckets, key)
		}
	}
}

func (rl *TopicRateLimiter) getOrCreateBucket(subject, topic string) *topicBucket {
	key := topicBucketKey{subject: subject, topic: topic}

	rl.mu.RLock()
	b, ok := rl.buckets[key]
	rl.mu.RUnlock()
	if ok {
		return b
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if b, ok = rl.buckets[key]; ok {
		return b
	}
	// If the map has reached its cap, fall back to a shared per-subject
	// overflow bucket instead of growing without bound.
	if len(rl.buckets) >= maxTopicBuckets {
		overflowKey := topicBucketKey{subject: subject, topic: ""}
		if ob, exists := rl.buckets[overflowKey]; exists {
			return ob
		}
		ob := &topicBucket{tokens: rl.capacity, lastRefillTS: time.Now()}
		rl.buckets[overflowKey] = ob
		return ob
	}
	b = &topicBucket{tokens: rl.capacity, lastRefillTS: time.Now()}
	rl.buckets[key] = b
	return b
}

func (rl *TopicRateLimiter) allow(subject, topic string, count int) bool {
	if count <= 0 {
		return true
	}
	b := rl.getOrCreateBucket(subject, topic)

	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if now.After(b.lastRefillTS) {
		elapsed := now.Sub(b.lastRefillTS).Seconds()
		b.tokens = min(rl.capacity, b.tokens+elapsed*rl.rate)
		b.lastRefillTS = now
	}

	if b.tokens >= float64(count) {
		b.tokens -= float64(count)
		return true
	}
	return false
}

func (rl *TopicRateLimiter) refund(subject, topic string, count int) {
	if count <= 0 {
		return
	}
	b := rl.getOrCreateBucket(subject, topic)
	b.mu.Lock()
	b.tokens = min(rl.capacity, b.tokens+float64(count))
	b.mu.Unlock()
}

// UnaryInterceptor returns a gRPC interceptor for topic rate limiting.
func (rl *TopicRateLimiter) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		subject := "anonymous"
		if claims, ok := auth.ClaimsFromContext(ctx); ok {
			subject = claims.Subject
		}

		switch r := req.(type) {
		case *types.PublishRequest:
			if r.Event != nil && r.Event.Topic != "" {
				if !rl.allow(subject, r.Event.Topic, 1) {
					return nil, status.Errorf(codes.ResourceExhausted,
						"topic rate limit exceeded for subject=%s topic=%s", subject, r.Event.Topic)
				}
			}
		case *types.PublishBatchRequest:
			if len(r.Events) > 0 {
				// Fast path: check if all events share one topic (common case)
				// without allocating a map.
				firstTopic := ""
				if r.Events[0] != nil {
					firstTopic = r.Events[0].Topic
				}
				sameTopic := true
				for _, ev := range r.Events[1:] {
					t := ""
					if ev != nil {
						t = ev.Topic
					}
					if t != firstTopic {
						sameTopic = false
						break
					}
				}
				if sameTopic {
					if firstTopic != "" && !rl.allow(subject, firstTopic, len(r.Events)) {
						return nil, status.Errorf(codes.ResourceExhausted,
							"topic rate limit exceeded for subject=%s topic=%s", subject, firstTopic)
					}
				} else {
					counts := make(map[string]int)
					for _, ev := range r.Events {
						if ev != nil && ev.Topic != "" {
							counts[ev.Topic]++
						}
					}
					type charged struct {
						topic string
						count int
					}
					applied := make([]charged, 0, len(counts))
					for topic, n := range counts {
						if !rl.allow(subject, topic, n) {
							for _, prev := range applied {
								rl.refund(subject, prev.topic, prev.count)
							}
							return nil, status.Errorf(codes.ResourceExhausted,
								"topic rate limit exceeded for subject=%s topic=%s", subject, topic)
						}
						applied = append(applied, charged{topic: topic, count: n})
					}
				}
			}
		}

		return handler(ctx, req)
	}
}

// TopicRateLimitInterceptor returns a topic rate limit interceptor, or a passthrough if rl is nil.
func TopicRateLimitInterceptor(rl *TopicRateLimiter) grpc.UnaryServerInterceptor {
	if rl == nil {
		return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			return handler(ctx, req)
		}
	}
	return rl.UnaryInterceptor()
}
