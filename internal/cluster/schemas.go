package cluster

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"time"
)

// Topic schemas are kept in the cluster metadata log, next to nodes and
// partition assignments, so that every node enforces the same versions and
// compatibility modes. The log holds them as plain data: the node that
// proposes a change has compiled the definition and checked compatibility
// (internal/api), and the command names the state of the topic it checked
// against, so that applying it decides nothing but whether that state is
// still the topic's. Every node applies the same entries to the same result,
// whatever its build would make of a definition.

// CapabilitySchemaRegistry: the build applies the schema commands of the
// cluster metadata log and keeps the schemas in its snapshots of it. A build
// without it answers those commands with an error and leaves the schemas out
// of its snapshots, so schemas are committed only once every Raft voter
// advertises it (SchemaWritesAllowed), and a cluster that holds schemas
// admits only voters that do (requiredCapabilities).
const CapabilitySchemaRegistry = "schema-registry/1"

// ErrSchemaConflict answers a schema change that was checked against a state
// of the topic that has changed since: another version was registered, or
// the topic's compatibility mode was changed, in between. Check it again.
var ErrSchemaConflict = errors.New("the topic's schemas changed while the change was checked")

// ErrSchemaRegistryUnsupported answers a schema change the cluster cannot
// commit yet, because some Raft voter cannot be shown to support
// CapabilitySchemaRegistry.
var ErrSchemaRegistryUnsupported = errors.New("the cluster cannot replicate schemas")

// SchemaVersion is one version of a topic's schema as the cluster metadata
// log holds it. The JSON names are those of schema.Schema.
type SchemaVersion struct {
	Version    int    `json:"version"`
	Type       string `json:"type"`
	Definition string `json:"definition"`
	// Hash is the FNV-64a hash of Definition and Descriptor.
	Hash       uint64 `json:"hash"`
	Descriptor []byte `json:"descriptor,omitempty"`
}

// TopicSchemas is what the cluster holds for one topic: its schema versions,
// in ascending order, and its compatibility mode, "" when none was set.
type TopicSchemas struct {
	Topic         string          `json:"topic"`
	Versions      []SchemaVersion `json:"versions,omitempty"`
	Compatibility string          `json:"compatibility,omitempty"`
}

// Latest returns the topic's latest version and its hash; 0 and 0 when the
// topic has none.
func (t TopicSchemas) Latest() (version int, hash uint64) {
	if len(t.Versions) == 0 {
		return 0, 0
	}
	last := t.Versions[len(t.Versions)-1]
	return last.Version, last.Hash
}

func (t *TopicSchemas) clone() TopicSchemas {
	cp := TopicSchemas{Topic: t.Topic, Compatibility: t.Compatibility}
	if len(t.Versions) > 0 {
		cp.Versions = make([]SchemaVersion, len(t.Versions))
		for i, v := range t.Versions {
			cp.Versions[i] = v.clone()
		}
	}
	return cp
}

func (v SchemaVersion) clone() SchemaVersion {
	if v.Descriptor != nil {
		v.Descriptor = slices.Clone(v.Descriptor)
	}
	return v
}

// SchemaAppend is the payload of CommandTypeAppendSchemas: versions to add
// to a topic, and the compatibility mode to give it, as checked against the
// state of the topic that BaseVersion, BaseHash and BaseCompatibility name.
// It applies only while that is still the topic's state; otherwise it is
// answered with ErrSchemaConflict and applies nothing.
type SchemaAppend struct {
	Topic string `json:"topic"`
	// BaseVersion and BaseHash are the topic's latest version and its hash
	// when the change was checked; 0 and 0 for a topic without versions.
	BaseVersion int    `json:"base_version"`
	BaseHash    uint64 `json:"base_hash,omitempty"`
	// BaseCompatibility is the topic's compatibility mode when the change was
	// checked; "" when none was set.
	BaseCompatibility string `json:"base_compatibility,omitempty"`
	// Versions are added after the latest, with numbers that rise from above
	// BaseVersion. They may be left out when only Compatibility is set.
	Versions []SchemaVersion `json:"versions,omitempty"`
	// Compatibility, unless "", becomes the topic's compatibility mode.
	Compatibility string `json:"compatibility,omitempty"`
}

// schemaCompatibility is the payload of CommandTypeSetSchemaCompatibility.
type schemaCompatibility struct {
	Topic string `json:"topic"`
	Mode  string `json:"mode"`
}

// applySchemaCommand applies a schema command and then reports the topic's
// new state to the listener. Reports are made in the order the changes are
// applied (notifyMu), and outside mu, as the listener compiles definitions
// and writes files.
func (f *ClusterFSM) applySchemaCommand(cmd Command, index uint64) interface{} {
	f.notifyMu.Lock()
	defer f.notifyMu.Unlock()

	f.mu.Lock()
	var (
		changed TopicSchemas
		err     error
	)
	switch cmd.Type {
	case CommandTypeAppendSchemas:
		changed, err = f.appendSchemasLocked(cmd.Payload)
	case CommandTypeSetSchemaCompatibility:
		changed, err = f.setSchemaCompatibilityLocked(cmd.Payload)
	default:
		err = fmt.Errorf("not a schema command: %d", cmd.Type)
	}
	if err == nil {
		f.schemaIndex = index
	}
	notify := f.onSchemaChange
	f.mu.Unlock()

	if err != nil {
		return err
	}
	if notify != nil {
		notify([]TopicSchemas{changed})
	}
	return nil
}

func (f *ClusterFSM) appendSchemasLocked(payload json.RawMessage) (TopicSchemas, error) {
	var req SchemaAppend
	if err := json.Unmarshal(payload, &req); err != nil {
		return TopicSchemas{}, err
	}
	if strings.TrimSpace(req.Topic) == "" {
		return TopicSchemas{}, fmt.Errorf("a schema append needs a topic")
	}
	if len(req.Versions) == 0 && req.Compatibility == "" {
		return TopicSchemas{}, fmt.Errorf("a schema append for topic %q adds nothing", req.Topic)
	}

	current := f.schemas[req.Topic]
	var have TopicSchemas
	if current != nil {
		have = *current
	}
	version, hash := have.Latest()
	if req.BaseVersion != version || req.BaseHash != hash {
		return TopicSchemas{}, fmt.Errorf("%w: topic %q is at version %d, and the change was checked against version %d",
			ErrSchemaConflict, req.Topic, version, req.BaseVersion)
	}
	if req.BaseCompatibility != have.Compatibility {
		return TopicSchemas{}, fmt.Errorf("%w: topic %q has compatibility mode %q, and the change was checked against %q",
			ErrSchemaConflict, req.Topic, have.Compatibility, req.BaseCompatibility)
	}
	previous := version
	for _, v := range req.Versions {
		if v.Version <= previous {
			return TopicSchemas{}, fmt.Errorf("schema versions of topic %q must rise from %d; got %d", req.Topic, previous, v.Version)
		}
		if strings.TrimSpace(v.Definition) == "" {
			return TopicSchemas{}, fmt.Errorf("schema version %d of topic %q has no definition", v.Version, req.Topic)
		}
		previous = v.Version
	}

	if current == nil {
		current = &TopicSchemas{Topic: req.Topic}
		if f.schemas == nil {
			f.schemas = make(map[string]*TopicSchemas)
		}
		f.schemas[req.Topic] = current
	}
	for _, v := range req.Versions {
		current.Versions = append(current.Versions, v.clone())
	}
	if req.Compatibility != "" {
		current.Compatibility = req.Compatibility
	}
	latest, _ := current.Latest()
	log.Printf("[FSM] Topic %q: schema at version %d, compatibility %q", req.Topic, latest, current.Compatibility)
	return current.clone(), nil
}

func (f *ClusterFSM) setSchemaCompatibilityLocked(payload json.RawMessage) (TopicSchemas, error) {
	var req schemaCompatibility
	if err := json.Unmarshal(payload, &req); err != nil {
		return TopicSchemas{}, err
	}
	if strings.TrimSpace(req.Topic) == "" || req.Mode == "" {
		return TopicSchemas{}, fmt.Errorf("a compatibility mode needs a topic and a mode")
	}
	current := f.schemas[req.Topic]
	if current == nil {
		current = &TopicSchemas{Topic: req.Topic}
		if f.schemas == nil {
			f.schemas = make(map[string]*TopicSchemas)
		}
		f.schemas[req.Topic] = current
	}
	current.Compatibility = req.Mode
	log.Printf("[FSM] Topic %q: compatibility %q", req.Topic, req.Mode)
	return current.clone(), nil
}

// schemaTopicsLocked returns copies of every topic's schemas, by topic name.
// The caller holds mu.
func (f *ClusterFSM) schemaTopicsLocked() []TopicSchemas {
	out := make([]TopicSchemas, 0, len(f.schemas))
	for _, t := range f.schemas {
		if t != nil {
			out = append(out, t.clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

// SchemaTopic returns a copy of what the cluster holds for one topic.
func (f *ClusterFSM) SchemaTopic(topic string) (TopicSchemas, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	t, ok := f.schemas[topic]
	if !ok || t == nil {
		return TopicSchemas{}, false
	}
	return t.clone(), true
}

// SchemaTopics returns copies of what the cluster holds for every topic.
func (f *ClusterFSM) SchemaTopics() []TopicSchemas {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.schemaTopicsLocked()
}

// SchemaIndex returns the index of the last metadata entry that changed any
// topic's schemas. A node that has applied it (AppliedIndex) holds every schema
// this FSM held when it was asked. Ask after reading a topic, and the index
// covers what was read.
func (f *ClusterFSM) SchemaIndex() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.schemaIndex
}

// HasSchemas reports whether the cluster holds a schema or compatibility
// mode for any topic.
func (f *ClusterFSM) HasSchemas() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.schemas) > 0
}

// SetOnSchemaChange registers what is told of the topics whose schemas
// change, with their new state. It is told at once of every topic the
// metadata holds so far, then of each change as it is applied, and of every
// topic again when a snapshot replaces the metadata. It runs on Raft's apply
// path, one report at a time and in order.
func (f *ClusterFSM) SetOnSchemaChange(fn func([]TopicSchemas)) {
	f.notifyMu.Lock()
	defer f.notifyMu.Unlock()
	f.mu.Lock()
	f.onSchemaChange = fn
	all := f.schemaTopicsLocked()
	f.mu.Unlock()
	if fn != nil && len(all) > 0 {
		fn(all)
	}
}

// snapshotState is what a snapshot of the cluster metadata holds: the
// cluster state, and the schemas beside it. The schemas are a key of the same
// JSON object, which builds that do not know them ignore.
type snapshotState struct {
	*ClusterState
	Schemas      map[string]*TopicSchemas `json:"schemas,omitempty"`
	AppliedIndex uint64                   `json:"applied_index,omitempty"`
}

// HasSchemas reports whether the cluster holds any topic schema or
// compatibility mode.
func (n *RaftNode) HasSchemas() bool { return n.fsm.HasSchemas() }

// SchemaTopic returns what the cluster holds for one topic.
func (n *RaftNode) SchemaTopic(topic string) (TopicSchemas, bool) { return n.fsm.SchemaTopic(topic) }

// SchemaTopics returns what the cluster holds for every topic.
func (n *RaftNode) SchemaTopics() []TopicSchemas { return n.fsm.SchemaTopics() }

// SetOnSchemaChange registers what is told of schema changes; see
// ClusterFSM.SetOnSchemaChange.
func (n *RaftNode) SetOnSchemaChange(fn func([]TopicSchemas)) { n.fsm.SetOnSchemaChange(fn) }

// AppliedIndex returns the highest Raft log index that has finished applying
// to this node's FSM (including schema listeners).
func (n *RaftNode) AppliedIndex() uint64 { return n.fsm.AppliedIndex() }

// SchemaIndex returns the index of the last metadata entry that changed any
// topic's schemas; see ClusterFSM.SchemaIndex.
func (n *RaftNode) SchemaIndex() uint64 { return n.fsm.SchemaIndex() }

// ProposeSchemaAppend commits a schema append and returns the index of its
// entry. Fails if not leader, and with ErrSchemaConflict if the topic has
// changed since the append was checked.
func (n *RaftNode) ProposeSchemaAppend(req SchemaAppend) (uint64, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return 0, fmt.Errorf("marshal schema append: %w", err)
	}
	return n.applyIndexed(&Command{Type: CommandTypeAppendSchemas, Payload: payload})
}

// ProposeSchemaCompatibility commits a topic's compatibility mode and returns
// the index of its entry.
func (n *RaftNode) ProposeSchemaCompatibility(topic, mode string) (uint64, error) {
	payload, err := json.Marshal(schemaCompatibility{Topic: topic, Mode: mode})
	if err != nil {
		return 0, fmt.Errorf("marshal schema compatibility: %w", err)
	}
	return n.applyIndexed(&Command{Type: CommandTypeSetSchemaCompatibility, Payload: payload})
}

// schemaStore is the part of the committed metadata that holds topic
// schemas; RaftNode implements it.
type schemaStore interface {
	IsLeader() bool
	HasSchemas() bool
	SchemaTopic(topic string) (TopicSchemas, bool)
	SchemaTopics() []TopicSchemas
	SchemaIndex() uint64
	ProposeSchemaAppend(req SchemaAppend) (uint64, error)
	ProposeSchemaCompatibility(topic, mode string) (uint64, error)
	AppliedIndex() uint64
}

func (m *Manager) schemaStore() schemaStore {
	m.mu.RLock()
	store := m.assignments
	m.mu.RUnlock()
	s, _ := store.(schemaStore)
	return s
}

// ReplicatesSchemas reports whether this node keeps topic schemas in the
// cluster metadata log: it is part of a cluster that runs Raft.
func (m *Manager) ReplicatesSchemas() bool { return m.schemaStore() != nil }

// SetOnSchemaChange registers what is told of the topics whose committed
// schemas change; see ClusterFSM.SetOnSchemaChange. Set it before Start, so
// that it hears of the schemas the node restores at its start.
func (m *Manager) SetOnSchemaChange(fn func([]TopicSchemas)) {
	m.mu.Lock()
	m.onSchemaChange = fn
	rn := m.raft
	m.mu.Unlock()
	if rn != nil {
		rn.SetOnSchemaChange(fn)
	}
}

// MetadataCurrent reports whether this node's copy of the committed cluster
// metadata, schemas included, is current; see RaftNode.MetadataCurrent.
func (m *Manager) MetadataCurrent() bool { return m.metadataCurrent() }

// SchemaTopic returns what the committed metadata holds for one topic.
func (m *Manager) SchemaTopic(topic string) (TopicSchemas, bool) {
	store := m.schemaStore()
	if store == nil {
		return TopicSchemas{}, false
	}
	return store.SchemaTopic(topic)
}

// SchemaIndex returns the index of the last metadata entry that changed any
// topic's schemas; see ClusterFSM.SchemaIndex.
func (m *Manager) SchemaIndex() uint64 {
	store := m.schemaStore()
	if store == nil {
		return 0
	}
	return store.SchemaIndex()
}

// SchemaTopics returns what the committed metadata holds for every topic.
func (m *Manager) SchemaTopics() []TopicSchemas {
	store := m.schemaStore()
	if store == nil {
		return nil
	}
	return store.SchemaTopics()
}

// SchemaWritesAllowed reports whether the cluster may commit a schema change.
// Once it holds a schema it may: from then on only voters that advertise
// CapabilitySchemaRegistry are admitted. Before that, every Raft voter has to
// be alive and advertise it, since a voter of an older build would leave the
// schemas out of its snapshots of the metadata.
func (m *Manager) SchemaWritesAllowed() error {
	store := m.schemaStore()
	if store == nil {
		return fmt.Errorf("%w: this node is not part of a cluster that runs Raft", ErrSchemaRegistryUnsupported)
	}
	if store.HasSchemas() {
		return nil
	}
	m.mu.RLock()
	assignments := m.assignments
	m.mu.RUnlock()
	lister, ok := assignments.(voterLister)
	if !ok {
		return nil
	}
	voters, err := lister.Voters()
	if err != nil {
		return fmt.Errorf("list Raft voters: %w", err)
	}
	var problems []string
	for _, v := range voters {
		have, alive := m.nodeCapabilities(v.ID)
		switch {
		case !alive:
			problems = append(problems, v.ID+" is not reachable")
		case !slices.Contains(have, CapabilitySchemaRegistry):
			problems = append(problems, v.ID+" runs a build without it")
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("%w until every Raft voter is up and advertises %s: %s",
			ErrSchemaRegistryUnsupported, CapabilitySchemaRegistry, strings.Join(problems, "; "))
	}
	return nil
}

// ProposeSchemaAppend commits a schema append on the Raft leader and returns
// the index of its entry. Elsewhere it answers ErrNotCoordinator. See
// SchemaAppend and SchemaWritesAllowed for the other refusals.
func (m *Manager) ProposeSchemaAppend(req SchemaAppend) (uint64, error) {
	store := m.schemaStore()
	if store == nil {
		return 0, fmt.Errorf("%w: this node is not part of a cluster that runs Raft", ErrSchemaRegistryUnsupported)
	}
	if !store.IsLeader() {
		return 0, ErrNotCoordinator
	}
	if err := m.SchemaWritesAllowed(); err != nil {
		return 0, err
	}
	return store.ProposeSchemaAppend(req)
}

// ProposeSchemaCompatibility commits a topic's compatibility mode on the Raft
// leader and returns the index of its entry. Elsewhere it answers
// ErrNotCoordinator.
func (m *Manager) ProposeSchemaCompatibility(topic, mode string) (uint64, error) {
	store := m.schemaStore()
	if store == nil {
		return 0, fmt.Errorf("%w: this node is not part of a cluster that runs Raft", ErrSchemaRegistryUnsupported)
	}
	if !store.IsLeader() {
		return 0, ErrNotCoordinator
	}
	if err := m.SchemaWritesAllowed(); err != nil {
		return 0, err
	}
	return store.ProposeSchemaCompatibility(topic, mode)
}

// WaitSchemaApplied waits until this node has applied the metadata entry at
// index, so that its schema registry holds what the entry committed.
func (m *Manager) WaitSchemaApplied(ctx context.Context, index uint64) error {
	store := m.schemaStore()
	if store == nil || index == 0 || store.AppliedIndex() >= index {
		return nil
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for store.AppliedIndex() < index {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

// SchemaCoordinator returns the node that commits schema changes, the Raft
// leader, and the address of its cluster port; ok is false while there is
// none, or this node does not know where it is.
func (m *Manager) SchemaCoordinator() (nodeID, addr string, ok bool) {
	leader := m.GetLeader()
	if leader == nil || leader.Address == "" {
		return "", "", false
	}
	return leader.ID, leader.Address, true
}

// PeerTLS returns the TLS configuration to dial another node's cluster port
// with, or nil when the nodes do not use TLS with each other.
func (m *Manager) PeerTLS() *tls.Config { return m.config.dialTLS() }
