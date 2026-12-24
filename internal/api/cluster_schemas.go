package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/cluster"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// SchemaWriter commits the topic schema changes of the admin API.
type SchemaWriter interface {
	// RegisterSchema registers definition as the topic's next version,
	// checked for compatibility under mode, or the topic's mode when mode is
	// "", which a non-empty mode also becomes. It returns the version, the
	// latest's when the definition is unchanged, and the topic's mode.
	RegisterSchema(ctx context.Context, topic string, schemaType schema.Type, definition string, mode schema.CompatibilityMode) (int, schema.CompatibilityMode, error)
	// SetSchemaCompatibility sets the topic's compatibility mode.
	SetSchemaCompatibility(ctx context.Context, topic string, mode schema.CompatibilityMode) error
}

// localSchemaWriter changes schemas on this node alone: a node outside a
// cluster.
type localSchemaWriter struct {
	registry *schema.Registry
}

func (w localSchemaWriter) RegisterSchema(_ context.Context, topic string, schemaType schema.Type, definition string, mode schema.CompatibilityMode) (int, schema.CompatibilityMode, error) {
	if err := w.registry.ValidateRegistration(topic, schemaType, definition, mode); err != nil {
		return 0, "", status.Errorf(codes.InvalidArgument, "%v", err)
	}
	version, effective, err := w.registry.RegisterWithCompatibility(topic, schemaType, definition, nil, mode)
	if err != nil {
		return 0, "", status.Errorf(codes.InvalidArgument, "register schema: %v", err)
	}
	return version, effective, nil
}

func (w localSchemaWriter) SetSchemaCompatibility(_ context.Context, topic string, mode schema.CompatibilityMode) error {
	if err := schema.ValidateTopic(topic); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if err := w.registry.SetCompatibility(topic, mode); err != nil {
		return status.Errorf(codes.Internal, "set compatibility: %v", err)
	}
	return nil
}

const (
	// maxSchemaDefinitionBytes bounds one definition committed to the cluster
	// metadata log, as the HTTP admin API bounds the request carrying it.
	maxSchemaDefinitionBytes = 1 << 20
	// maxSchemaImportBytes bounds the definitions one import request carries;
	// a longer history is imported over several.
	maxSchemaImportBytes = 8 << 20
	// schemaApplyWait bounds how long a node waits to have applied a change it
	// asked for, so that what it answers next includes it.
	schemaApplyWait = 5 * time.Second
	// schemaForwardTimeout bounds one request to the Raft leader.
	schemaForwardTimeout = 15 * time.Second
)

// schemaCluster is what ClusterSchemas needs of the cluster; *cluster.Manager
// has it.
type schemaCluster interface {
	IsLeader() bool
	MetadataCurrent() bool
	SchemaTopic(topic string) (cluster.TopicSchemas, bool)
	SchemaIndex() uint64
	ProposeSchemaAppend(req cluster.SchemaAppend) (uint64, error)
	ProposeSchemaCompatibility(topic, mode string) (uint64, error)
	WaitSchemaApplied(ctx context.Context, index uint64) error
	SchemaCoordinator() (nodeID, addr string, ok bool)
	PeerTLS() *tls.Config
}

// schemaForwarder asks the node at addr, the Raft leader, to commit a change.
type schemaForwarder func(ctx context.Context, addr string, tlsConfig *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error)

// ClusterSchemas commits topic schemas to the cluster metadata log, so that
// every node enforces the same versions and compatibility modes.
//
// The Raft leader checks each change against the topic as the log holds it,
// and the command it commits names that state, so a change checked against a
// state that has moved on is refused and checked again. Any other node passes
// the request on to the leader and, before it answers, waits to have applied
// the change itself. Each node's registry is a copy of the log's schemas
// (SchemaChangeListener).
//
// Schemas a node held only in its own files, as every node did before schemas
// were replicated, are imported once the cluster can take them (Start).
type ClusterSchemas struct {
	cluster  schemaCluster
	registry *schema.Registry
	nodeID   string
	forward  schemaForwarder

	// currentWait bounds how long the leader waits for its copy of the
	// metadata to be current; retryFor how long a request is retried while
	// there is no leader to take it; importEvery how often the import of
	// this node's own schemas is tried.
	currentWait time.Duration
	retryFor    time.Duration
	importEvery time.Duration

	startOnce sync.Once
	done      chan struct{}
}

// NewClusterSchemas returns the schema writer of a node in a cluster that runs
// Raft.
func NewClusterSchemas(c *cluster.Manager, registry *schema.Registry, nodeID string) *ClusterSchemas {
	return newClusterSchemas(c, registry, nodeID, forwardSchemaChange)
}

func newClusterSchemas(c schemaCluster, registry *schema.Registry, nodeID string, forward schemaForwarder) *ClusterSchemas {
	return &ClusterSchemas{
		cluster:     c,
		registry:    registry,
		nodeID:      nodeID,
		forward:     forward,
		currentWait: 5 * time.Second,
		retryFor:    10 * time.Second,
		importEvery: 3 * time.Second,
		done:        make(chan struct{}),
	}
}

// SchemaChangeListener returns what tells registry of the schemas the cluster
// commits; give it to cluster.Manager.SetOnSchemaChange before the manager
// starts.
func SchemaChangeListener(registry *schema.Registry) func([]cluster.TopicSchemas) {
	return func(topics []cluster.TopicSchemas) {
		replicated := make([]schema.ReplicatedTopic, 0, len(topics))
		for _, t := range topics {
			replicated = append(replicated, toReplicatedTopic(t))
		}
		registry.ApplyReplicated(replicated)
	}
}

func toReplicatedTopic(t cluster.TopicSchemas) schema.ReplicatedTopic {
	out := schema.ReplicatedTopic{Topic: t.Topic, Compatibility: schema.CompatibilityMode(t.Compatibility)}
	for _, v := range t.Versions {
		out.Versions = append(out.Versions, fromClusterVersion(t.Topic, v))
	}
	return out
}

func fromClusterVersion(topic string, v cluster.SchemaVersion) schema.Schema {
	return schema.Schema{
		Topic:      topic,
		Version:    v.Version,
		Type:       schema.Type(v.Type),
		Definition: v.Definition,
		Hash:       v.Hash,
		Descriptor: v.Descriptor,
	}
}

func toClusterVersion(s schema.Schema) cluster.SchemaVersion {
	return cluster.SchemaVersion{
		Version:    s.Version,
		Type:       string(s.Type),
		Definition: s.Definition,
		Hash:       schema.HashOf(s.Definition, s.Descriptor),
		Descriptor: s.Descriptor,
	}
}

// RegisterSchema registers a version for the whole cluster; see SchemaWriter.
func (c *ClusterSchemas) RegisterSchema(ctx context.Context, topic string, schemaType schema.Type, definition string, mode schema.CompatibilityMode) (int, schema.CompatibilityMode, error) {
	if err := schema.ValidateTopic(topic); err != nil {
		return 0, "", status.Error(codes.InvalidArgument, err.Error())
	}
	if len(definition) > maxSchemaDefinitionBytes {
		return 0, "", status.Errorf(codes.InvalidArgument, "schema definition exceeds %d bytes", maxSchemaDefinitionBytes)
	}
	if err := schema.ValidateDefinition(schemaType, definition); err != nil {
		return 0, "", status.Errorf(codes.InvalidArgument, "invalid schema definition: %v", err)
	}
	resp, err := c.commit(ctx, &types.RaftSchemaRequest{
		Operation:         types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_REGISTER,
		Topic:             topic,
		SchemaType:        string(schemaType),
		Definition:        definition,
		CompatibilityMode: string(mode),
		FromNodeId:        c.nodeID,
	})
	if err != nil {
		return 0, "", err
	}
	return int(resp.GetVersion()), schema.CompatibilityMode(resp.GetCompatibilityMode()), nil
}

// SetSchemaCompatibility sets a topic's mode for the whole cluster.
func (c *ClusterSchemas) SetSchemaCompatibility(ctx context.Context, topic string, mode schema.CompatibilityMode) error {
	if err := schema.ValidateTopic(topic); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	_, err := c.commit(ctx, &types.RaftSchemaRequest{
		Operation:         types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_SET_COMPATIBILITY,
		Topic:             topic,
		CompatibilityMode: string(mode),
		FromNodeId:        c.nodeID,
	})
	return err
}

// commit has the Raft leader commit req: this node, if it leads, or the
// leader it passes req on to. It retries while there is no leader to take
// it, then waits to have applied the change itself.
func (c *ClusterSchemas) commit(ctx context.Context, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	deadline := time.Now().Add(c.retryFor)
	for {
		resp, err := c.commitOnce(ctx, req)
		if err == nil {
			waitCtx, cancel := context.WithTimeout(ctx, schemaApplyWait)
			if werr := c.cluster.WaitSchemaApplied(waitCtx, resp.GetAppliedIndex()); werr != nil {
				slog.Warn("a schema change is committed, but this node has not applied it yet; it will shortly",
					"topic", req.GetTopic(), "index", resp.GetAppliedIndex(), "error", werr)
			}
			cancel()
			return resp, nil
		}
		if status.Code(err) != codes.Unavailable || ctx.Err() != nil || time.Now().After(deadline) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (c *ClusterSchemas) commitOnce(ctx context.Context, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	if c.cluster.IsLeader() {
		return c.Propose(ctx, req)
	}
	leaderID, addr, ok := c.cluster.SchemaCoordinator()
	if !ok {
		return nil, status.Error(codes.Unavailable, "the cluster has no Raft leader at the moment to commit the schema change; try again")
	}
	resp, err := c.forward(ctx, addr, c.cluster.PeerTLS(), req)
	if status.Code(err) == codes.Unimplemented {
		return nil, status.Errorf(codes.FailedPrecondition,
			"the Raft leader %s runs a build that does not replicate schemas; upgrade every node first", leaderID)
	}
	return resp, err
}

// forwardSchemaChange asks the node at addr to commit a schema change, over
// the port the nodes use with each other.
func forwardSchemaChange(ctx context.Context, addr string, tlsConfig *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	creds := insecure.NewCredentials()
	if tlsConfig != nil {
		creds = credentials.NewTLS(tlsConfig)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reach the Raft leader at %s: %v", addr, err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, schemaForwardTimeout)
	defer cancel()
	return types.NewRaftServiceClient(conn).ProposeSchema(ctx, req)
}

// Propose commits a schema change as the Raft leader. Another node's request
// comes here too (RaftServiceHandler.ProposeSchema), and is checked as fully
// as this node's own.
func (c *ClusterSchemas) Propose(ctx context.Context, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if !c.cluster.IsLeader() {
		return nil, status.Error(codes.Unavailable, "this node is not the Raft leader; try again")
	}
	if err := schema.ValidateTopic(req.GetTopic()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := c.awaitCurrent(ctx); err != nil {
		return nil, err
	}
	switch req.GetOperation() {
	case types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_REGISTER:
		return c.registerOnLeader(req)
	case types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_SET_COMPATIBILITY:
		return c.setCompatibilityOnLeader(req)
	case types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_IMPORT:
		return c.importOnLeader(req)
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown schema operation %v", req.GetOperation())
	}
}

// awaitCurrent waits for the leader's copy of the metadata to hold every
// entry committed before its term, so that it checks changes against the
// topic's latest state. A change checked against an older one would only be
// refused as a conflict.
func (c *ClusterSchemas) awaitCurrent(ctx context.Context) error {
	if c.cluster.MetadataCurrent() {
		return nil
	}
	deadline := time.NewTimer(c.currentWait)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !c.cluster.MetadataCurrent() {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-deadline.C:
			return status.Error(codes.Unavailable, "the Raft leader has not caught up with the cluster metadata yet; try again")
		case <-ticker.C:
		}
	}
	return nil
}

// maxConflictRetries bounds how often a change is checked again because the
// topic changed meanwhile.
const maxConflictRetries = 5

func (c *ClusterSchemas) registerOnLeader(req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	topic := req.GetTopic()
	schemaType, err := schema.ParseType(req.GetSchemaType())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	var mode schema.CompatibilityMode
	if req.GetCompatibilityMode() != "" {
		if mode, err = schema.ParseCompatibilityMode(req.GetCompatibilityMode()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if len(req.GetDefinition()) > maxSchemaDefinitionBytes {
		return nil, status.Errorf(codes.InvalidArgument, "schema definition exceeds %d bytes", maxSchemaDefinitionBytes)
	}

	for attempt := 0; ; attempt++ {
		state, _ := c.cluster.SchemaTopic(topic)
		var latest *schema.Schema
		if n := len(state.Versions); n > 0 {
			s := fromClusterVersion(topic, state.Versions[n-1])
			latest = &s
		}
		effective := mode
		if effective == "" {
			effective = schema.CompatibilityMode(state.Compatibility)
		}
		if effective == "" {
			effective = schema.CompatBackward
		}
		next, unchanged, err := schema.PrepareNext(latest, effective, topic, schemaType, req.GetDefinition(), req.GetFileDescriptor())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		change := cluster.SchemaAppend{Topic: topic, BaseCompatibility: state.Compatibility}
		change.BaseVersion, change.BaseHash = state.Latest()
		if !unchanged {
			change.Versions = []cluster.SchemaVersion{toClusterVersion(next)}
		}
		if mode != "" && string(mode) != state.Compatibility {
			change.Compatibility = string(mode)
		}
		resp := &types.RaftSchemaResponse{Version: int32(next.Version), CompatibilityMode: string(effective)}
		if len(change.Versions) == 0 && change.Compatibility == "" {
			// Nothing changes. The caller still waits until its node has what
			// it is told of, which it may not have applied yet.
			resp.AppliedIndex = c.cluster.SchemaIndex()
			return resp, nil
		}
		index, err := c.cluster.ProposeSchemaAppend(change)
		if errors.Is(err, cluster.ErrSchemaConflict) && attempt < maxConflictRetries {
			continue
		}
		if err != nil {
			return nil, schemaProposalError(err)
		}
		resp.AppliedIndex = index
		slog.Info("schema registered for the cluster", "topic", topic, "version", next.Version,
			"unchanged", unchanged, "compatibility", effective, "asked_by", req.GetFromNodeId())
		return resp, nil
	}
}

func (c *ClusterSchemas) setCompatibilityOnLeader(req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	mode, err := schema.ParseCompatibilityMode(req.GetCompatibilityMode())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	resp := &types.RaftSchemaResponse{CompatibilityMode: string(mode)}
	if state, _ := c.cluster.SchemaTopic(req.GetTopic()); state.Compatibility == string(mode) {
		resp.AppliedIndex = c.cluster.SchemaIndex()
		return resp, nil
	}
	index, err := c.cluster.ProposeSchemaCompatibility(req.GetTopic(), string(mode))
	if err != nil {
		return nil, schemaProposalError(err)
	}
	resp.AppliedIndex = index
	slog.Info("schema compatibility set for the cluster", "topic", req.GetTopic(), "compatibility", mode, "asked_by", req.GetFromNodeId())
	return resp, nil
}

// importOnLeader adds the versions a node held on its own that come after
// the cluster's latest, and its mode if the cluster has none, provided that
// every version both hold is the same. Otherwise the cluster keeps its own.
func (c *ClusterSchemas) importOnLeader(req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
	topic := req.GetTopic()
	var mode schema.CompatibilityMode
	if req.GetCompatibilityMode() != "" {
		var err error
		if mode, err = schema.ParseCompatibilityMode(req.GetCompatibilityMode()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	offered := make([]schema.Schema, 0, len(req.GetVersions()))
	previous := 0
	for _, v := range req.GetVersions() {
		schemaType, err := schema.ParseType(v.GetSchemaType())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "version %d: %v", v.GetVersion(), err)
		}
		if int(v.GetVersion()) <= previous {
			return nil, status.Errorf(codes.InvalidArgument, "versions must rise; got %d after %d", v.GetVersion(), previous)
		}
		if len(v.GetDefinition()) == 0 {
			return nil, status.Errorf(codes.InvalidArgument, "version %d has no definition", v.GetVersion())
		}
		previous = int(v.GetVersion())
		offered = append(offered, schema.Schema{Topic: topic, Version: previous, Type: schemaType, Definition: v.GetDefinition(), Descriptor: v.GetFileDescriptor()})
	}

	for attempt := 0; ; attempt++ {
		state, _ := c.cluster.SchemaTopic(topic)
		byVersion := make(map[int]cluster.SchemaVersion, len(state.Versions))
		for _, v := range state.Versions {
			byVersion[v.Version] = v
		}
		latest, _ := state.Latest()
		var extras []cluster.SchemaVersion
		for _, s := range offered {
			if have, ok := byVersion[s.Version]; ok {
				if have.Type != string(s.Type) || have.Definition != s.Definition || !bytes.Equal(have.Descriptor, s.Descriptor) {
					return c.conflictResponse(topic, s.Version, req.GetFromNodeId()), nil
				}
				continue
			}
			if s.Version <= latest {
				return c.conflictResponse(topic, s.Version, req.GetFromNodeId()), nil
			}
			extras = append(extras, toClusterVersion(s))
		}
		change := cluster.SchemaAppend{Topic: topic, BaseCompatibility: state.Compatibility, Versions: extras}
		change.BaseVersion, change.BaseHash = state.Latest()
		if state.Compatibility == "" && mode != "" {
			change.Compatibility = string(mode)
		}
		if len(change.Versions) == 0 && change.Compatibility == "" {
			return &types.RaftSchemaResponse{
				ImportResult: types.RaftSchemaImportResult_RAFT_SCHEMA_IMPORT_RESULT_PRESENT,
				AppliedIndex: c.cluster.SchemaIndex(),
			}, nil
		}
		index, err := c.cluster.ProposeSchemaAppend(change)
		if errors.Is(err, cluster.ErrSchemaConflict) && attempt < maxConflictRetries {
			continue
		}
		if err != nil {
			return nil, schemaProposalError(err)
		}
		slog.Info("imported a node's own schemas into the cluster", "topic", topic, "versions", len(extras),
			"compatibility", change.Compatibility, "from", req.GetFromNodeId())
		return &types.RaftSchemaResponse{
			ImportResult: types.RaftSchemaImportResult_RAFT_SCHEMA_IMPORT_RESULT_IMPORTED,
			AppliedIndex: index,
		}, nil
	}
}

func (c *ClusterSchemas) conflictResponse(topic string, version int, from string) *types.RaftSchemaResponse {
	slog.Warn("a node's own schemas of a topic differ from the cluster's; the cluster keeps its own",
		"topic", topic, "version", version, "from", from)
	return &types.RaftSchemaResponse{
		ImportResult:    types.RaftSchemaImportResult_RAFT_SCHEMA_IMPORT_RESULT_CONFLICT,
		ConflictVersion: int32(version),
		AppliedIndex:    c.cluster.SchemaIndex(),
	}
}

// schemaProposalError turns a failure to commit a schema change into a status.
func schemaProposalError(err error) error {
	switch {
	case errors.Is(err, cluster.ErrSchemaRegistryUnsupported):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, cluster.ErrSchemaConflict):
		return status.Errorf(codes.Aborted, "%v; try again", err)
	default:
		// No longer the leader, or the log did not take the entry in time.
		return status.Errorf(codes.Unavailable, "commit the schema change: %v", err)
	}
}

// Start imports the schemas this node holds in its own files into the
// cluster, in the background, until none is left or ctx ends. Each topic is
// settled against what this node has applied of the cluster's schemas:
//   - the cluster holds all of it: the node's own copy is dropped;
//   - the node holds versions after the cluster's latest, or a mode the
//     cluster lacks: the leader is asked to import them;
//   - the histories differ: the cluster's stands, and the node's differing
//     files are set aside as *.conflict.
//
// Until a topic is settled, the node enforces its own versions of it unless
// the cluster holds some.
func (c *ClusterSchemas) Start(ctx context.Context) {
	c.startOnce.Do(func() {
		go func() {
			defer close(c.done)
			c.importLocal(ctx)
		}()
	})
}

func (c *ClusterSchemas) importLocal(ctx context.Context) {
	ticker := time.NewTicker(c.importEvery)
	defer ticker.Stop()
	held := len(c.registry.LocalTopics())
	lastReason := ""
	for {
		done, reason := c.importPass(ctx)
		if done {
			if held > 0 {
				slog.Info("this node's own schemas are settled with the cluster's", "topics", held)
			}
			return
		}
		if reason != "" && reason != lastReason {
			slog.Info("this node's own schemas wait to be imported into the cluster", "reason", reason)
			lastReason = reason
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// importPass settles each topic this node holds on its own once; done is set
// when none is left, and reason says what holds the rest back.
func (c *ClusterSchemas) importPass(ctx context.Context) (done bool, reason string) {
	locals := c.registry.LocalTopics()
	if len(locals) == 0 {
		return true, ""
	}
	if !c.cluster.MetadataCurrent() {
		return false, "this node's copy of the cluster metadata is not current yet"
	}
	for _, local := range locals {
		if c.settleLocal(local) {
			continue
		}
		resp, err := c.commit(ctx, c.importRequest(local))
		if err != nil {
			reason = status.Convert(err).Message()
			if status.Code(err) == codes.InvalidArgument {
				// It is this topic that is refused, and it will be again.
				reason = "topic " + local.Topic + ": " + reason
				continue
			}
			return false, reason
		}
		if resp.GetImportResult() == types.RaftSchemaImportResult_RAFT_SCHEMA_IMPORT_RESULT_IMPORTED {
			slog.Info("imported this node's own schemas of a topic into the cluster", "topic", local.Topic)
		}
		// commit waited for this node to have applied what the answer rests on;
		// settle the topic against its copy now, or on a later pass.
		c.settleLocal(local)
	}
	return len(c.registry.LocalTopics()) == 0, reason
}

// settleLocal settles a topic this node holds on its own against its copy of
// the cluster's schemas, and reports whether that is done.
func (c *ClusterSchemas) settleLocal(local schema.LocalTopic) bool {
	replicated, _ := c.registry.Replicated(local.Topic)
	switch outcome, at := schema.CompareLocal(replicated, local); outcome {
	case schema.LocalCovered:
		c.registry.ForgetLocal(local.Topic)
		return true
	case schema.LocalDiverged:
		slog.Warn("this node's own schemas of a topic differ from the cluster's; the cluster's are enforced, "+
			"and this node's differing schema files are kept as *.conflict. Register a version through the admin API to change the cluster's",
			"topic", local.Topic, "first_different_version", at)
		c.registry.SetAsideLocal(local.Topic)
		c.registry.ForgetLocal(local.Topic)
		return true
	default:
		return false
	}
}

// importRequest offers the leader this node's versions of a topic after its
// copy of the cluster's latest, up to maxSchemaImportBytes at a time.
func (c *ClusterSchemas) importRequest(local schema.LocalTopic) *types.RaftSchemaRequest {
	req := &types.RaftSchemaRequest{
		Operation:         types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_IMPORT,
		Topic:             local.Topic,
		CompatibilityMode: string(local.Compatibility),
		FromNodeId:        c.nodeID,
	}
	replicated, _ := c.registry.Replicated(local.Topic)
	latest := 0
	if n := len(replicated.Versions); n > 0 {
		latest = replicated.Versions[n-1].Version
	}
	size := 0
	for _, s := range local.Versions {
		if s.Version <= latest {
			continue
		}
		size += len(s.Definition) + len(s.Descriptor)
		if size > maxSchemaImportBytes && len(req.Versions) > 0 {
			break
		}
		req.Versions = append(req.Versions, &types.RaftSchemaVersion{
			Version:        int32(s.Version),
			SchemaType:     string(s.Type),
			Definition:     s.Definition,
			FileDescriptor: s.Descriptor,
		})
	}
	return req
}
