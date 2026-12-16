package circuitbreaker

import (
	"sync"
	"time"
)

// State represents the circuit breaker state.
type State int32

const (
	StateClosed   State = iota // Normal operation
	StateOpen                  // Failing, reject fast
	StateHalfOpen              // Testing if recovered
)

// String returns a stable name for the circuit state (closed/open/half-open).
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Config controls circuit breaker behavior.
// A FailureThreshold of 0 disables tripping (Allow always returns true).
type Config struct {
	// FailureThreshold is consecutive failures required to open the circuit.
	// 0 disables the breaker (never opens).
	FailureThreshold int
	// SuccessThreshold is consecutive successes in half-open required to close.
	SuccessThreshold int
	// Timeout is how long the breaker stays open before probing half-open.
	Timeout time.Duration
}

// DefaultConfig returns safe defaults.
func DefaultConfig() Config {
	return Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          10 * time.Second,
	}
}

// CircuitBreaker is a per-target resilience gate (closed → open → half-open).
type CircuitBreaker struct {
	cfg Config // trip thresholds and open timeout

	mu               sync.Mutex
	state            State
	failures         int       // consecutive failures while closed
	successes        int       // consecutive successes while half-open
	halfOpenInFlight int       // bounded concurrent probes while half-open
	lastFailAt       time.Time // wall time of last recorded failure
}

// New creates a circuit breaker.
func New(cfg Config) *CircuitBreaker {
	return &CircuitBreaker{
		cfg:   cfg,
		state: StateClosed,
	}
}

func (cb *CircuitBreaker) halfOpenLimit() int {
	if cb.cfg.SuccessThreshold > 0 {
		return cb.cfg.SuccessThreshold
	}
	return 1
}

// Allow returns true if the request should proceed.
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		if time.Since(cb.lastFailAt) > cb.cfg.Timeout {
			cb.state = StateHalfOpen
			cb.failures = 0
			cb.successes = 0
			cb.halfOpenInFlight = 1
			return true
		}
		return false
	case StateHalfOpen:
		if cb.halfOpenInFlight >= cb.halfOpenLimit() {
			return false
		}
		cb.halfOpenInFlight++
		return true
	default:
		return true
	}
}

// RecordSuccess marks a successful call.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateHalfOpen:
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		cb.successes++
		if cb.successes >= cb.halfOpenLimit() {
			cb.state = StateClosed
			cb.failures = 0
			cb.successes = 0
			cb.halfOpenInFlight = 0
		}
	case StateClosed:
		cb.failures = 0
	}
}

// RecordFailure marks a failed call.
func (cb *CircuitBreaker) RecordFailure() {
	// A non-positive FailureThreshold disables the breaker.
	if cb.cfg.FailureThreshold <= 0 {
		return
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.lastFailAt = time.Now()

	switch cb.state {
	case StateHalfOpen:
		cb.state = StateOpen
		cb.successes = 0
		cb.halfOpenInFlight = 0
	case StateClosed:
		cb.failures++
		if cb.failures >= cb.cfg.FailureThreshold {
			cb.state = StateOpen
			cb.halfOpenInFlight = 0
		}
	}
}

// ReleaseProbe returns a half-open probe slot without changing breaker state
// when an allowed request ends neutrally (for example, caller cancellation
// before receiving a server answer).
func (cb *CircuitBreaker) ReleaseProbe() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateHalfOpen && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
}

// CurrentState returns current state (for observability).
func (cb *CircuitBreaker) CurrentState() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// Manager holds per-address circuit breakers.
// Manager owns a map of per-address CircuitBreakers sharing one Config.
type Manager struct {
	mu       sync.RWMutex               // guards breakers map
	breakers map[string]*CircuitBreaker // address → breaker
	cfg      Config                     // template config for new breakers
}

// NewManager creates a breaker manager with empty per-address state.
func NewManager(cfg Config) *Manager {
	return &Manager{
		breakers: make(map[string]*CircuitBreaker),
		cfg:      cfg,
	}
}

// ForAddress returns the breaker for a target address.
func (m *Manager) ForAddress(addr string) *CircuitBreaker {
	m.mu.RLock()
	cb, ok := m.breakers[addr]
	m.mu.RUnlock()
	if ok {
		return cb
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	cb, ok = m.breakers[addr]
	if !ok {
		cb = New(m.cfg)
		m.breakers[addr] = cb
	}
	return cb
}
