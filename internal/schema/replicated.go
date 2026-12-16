package schema

import (
	"bytes"
	"log/slog"
	"sort"
)

// ReplicatedTopic is what the cluster metadata log holds for one topic: its
// versions, ascending, and its compatibility mode, "" when none was set.
type ReplicatedTopic struct {
	Topic         string
	Versions      []Schema
	Compatibility CompatibilityMode
}

// LocalTopic is what this node holds of a topic on its own: versions read
// from its schema directory and the mode from its compatibility file.
type LocalTopic struct {
	Topic         string
	Versions      []Schema
	Compatibility CompatibilityMode
}

// sameStored reports whether a and b hold the same version of a topic with the
// same definition. Unlike sameContent it does not trust the recorded hash,
// which a file written by hand may get wrong.
func sameStored(a, b Schema) bool {
	return a.Topic == b.Topic && a.Version == b.Version && a.Type == b.Type &&
		a.Definition == b.Definition && bytes.Equal(a.Descriptor, b.Descriptor)
}

// isCompiled reports whether s holds what Validate needs of its definition.
func isCompiled(s Schema) bool {
	switch s.Type {
	case TypeJSON:
		return s.parsedJSON != nil || s.legacyJSON != nil
	case TypeAvro:
		return s.parsedAvro != nil
	default:
		return s.Type == TypeProtobuf
	}
}

// ApplyReplicated makes the registry hold what the cluster holds for topics,
// which then take precedence over this node's own versions and modes of
// them, and saves it in the schema directory: a file of this node that holds
// another definition of a version the cluster holds is set aside as
// <name>.conflict. A definition this build cannot compile strictly falls back
// as on Load; one it cannot compile at all leaves payloads of the topic to
// be checked against its text, which refuses them.
func (r *Registry) ApplyReplicated(topics []ReplicatedTopic) {
	if len(topics) == 0 {
		return
	}

	// Compile outside mu, reusing what this node has compiled of the same
	// versions: publishes are checked under it.
	compiled := make([]*replicatedTopic, len(topics))
	r.mu.RLock()
	reuse := make([]map[int]Schema, len(topics))
	for i, t := range topics {
		reuse[i] = make(map[int]Schema)
		var have []Schema
		if rt := r.replicated[t.Topic]; rt != nil {
			have = append(have, rt.versions...)
		}
		have = append(have, r.schemas[t.Topic]...)
		for _, s := range have {
			reuse[i][s.Version] = s
		}
	}
	r.mu.RUnlock()

	for i, t := range topics {
		rt := &replicatedTopic{mode: t.Compatibility, versions: make([]Schema, 0, len(t.Versions))}
		for _, v := range t.Versions {
			v.Topic = t.Topic
			if known, ok := reuse[i][v.Version]; ok && sameStored(known, v) && isCompiled(known) {
				v.parsedJSON, v.parsedAvro, v.legacyJSON = known.parsedJSON, known.parsedAvro, known.legacyJSON
			} else if err := compileStored(&v, "cluster metadata"); err != nil {
				slog.Error("a schema the cluster holds does not compile on this node; payloads of the topic are checked against its text, which refuses them",
					"topic", t.Topic, "version", v.Version, "type", v.Type, "error", err)
			}
			rt.versions = append(rt.versions, v)
		}
		compiled[i] = rt
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for i, t := range topics {
		r.replicated[t.Topic] = compiled[i]
		r.mirrorLocked(t.Topic, compiled[i].versions)
	}
	if err := r.writeModesLocked(); err != nil {
		slog.Warn("could not save the compatibility modes the cluster holds to this node's schema directory", "error", err)
	}
}

// mirrorLocked saves a topic's replicated versions in the schema directory.
// The caller holds mu.
func (r *Registry) mirrorLocked(topic string, versions []Schema) {
	for _, s := range versions {
		if file, ok := r.files[topic][s.Version]; ok {
			if sameStored(file.schema, s) {
				continue
			}
			r.setAsideLocked(topic, s.Version, "the cluster holds another definition of this version")
		}
		if err := r.writeFileLocked(s); err != nil {
			slog.Warn("could not save a schema the cluster holds to this node's schema directory; it is enforced all the same",
				"topic", topic, "version", s.Version, "error", err)
		}
	}
}

// Replicated returns what the registry holds of the cluster's schemas for
// topic: the state of the cluster metadata this node has applied.
func (r *Registry) Replicated(topic string) (ReplicatedTopic, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rt := r.replicated[topic]
	if rt == nil {
		return ReplicatedTopic{Topic: topic}, false
	}
	return ReplicatedTopic{Topic: topic, Versions: append([]Schema(nil), rt.versions...), Compatibility: rt.mode}, true
}

// LocalStatus says how what a node holds of a topic on its own stands
// against what the cluster holds of it.
type LocalStatus int

const (
	// LocalCovered: the cluster holds every version the node holds, and a
	// compatibility mode if the node holds one. Nothing is left to import.
	LocalCovered LocalStatus = iota
	// LocalAhead: the node holds versions after the cluster's latest, or a
	// mode for a topic the cluster holds none for, and is to import them.
	LocalAhead
	// LocalDiverged: the cluster holds another definition of a version the
	// node holds, or lacks one older than its latest. The cluster's history
	// stands.
	LocalDiverged
)

// CompareLocal compares what a node holds of a topic on its own with what the
// cluster holds, version by version. For LocalDiverged it also returns the
// first version the two differ at.
func CompareLocal(cluster ReplicatedTopic, local LocalTopic) (LocalStatus, int) {
	byVersion := make(map[int]Schema, len(cluster.Versions))
	latest := 0
	for _, s := range cluster.Versions {
		byVersion[s.Version] = s
		latest = max(latest, s.Version)
	}
	ahead := false
	for _, l := range local.Versions {
		l.Topic = cluster.Topic
		if c, ok := byVersion[l.Version]; ok {
			c.Topic = cluster.Topic
			if !sameStored(c, l) {
				return LocalDiverged, l.Version
			}
			continue
		}
		if l.Version <= latest {
			return LocalDiverged, l.Version
		}
		ahead = true
	}
	if ahead || (local.Compatibility != "" && cluster.Compatibility == "") {
		return LocalAhead, 0
	}
	return LocalCovered, 0
}

// LocalTopics returns what this node holds on its own, by topic name: the
// versions it read from its schema directory and the modes of its
// compatibility file, as long as they have not been settled against the
// cluster's (ForgetLocal). In a cluster these are the candidates to import.
func (r *Registry) LocalTopics() []LocalTopic {
	r.mu.RLock()
	defer r.mu.RUnlock()
	byTopic := make(map[string]*LocalTopic)
	for topic, versions := range r.schemas {
		if len(versions) > 0 {
			byTopic[topic] = &LocalTopic{Topic: topic, Versions: append([]Schema(nil), versions...)}
		}
	}
	for topic, mode := range r.compatModes {
		if mode == "" {
			continue
		}
		lt := byTopic[topic]
		if lt == nil {
			lt = &LocalTopic{Topic: topic}
			byTopic[topic] = lt
		}
		lt.Compatibility = mode
	}
	out := make([]LocalTopic, 0, len(byTopic))
	for _, lt := range byTopic {
		out = append(out, *lt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

// ForgetLocal drops what this node holds of topic on its own, once the
// cluster holds it or has been found to hold something else: from then on
// the cluster's versions and mode of the topic alone apply on this node.
func (r *Registry) ForgetLocal(topic string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.schemas, topic)
	delete(r.compatModes, topic)
	if err := r.writeModesLocked(); err != nil {
		slog.Warn("could not save the compatibility modes to this node's schema directory", "error", err)
	}
}

// SetAsideLocal sets aside every schema file of topic that does not hold the
// cluster's definition of its version, as <name>.conflict, so that it is no
// longer loaded: the cluster's history of the topic differs from this node's.
func (r *Registry) SetAsideLocal(topic string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	clusterVersions := make(map[int]Schema)
	if rt := r.replicated[topic]; rt != nil {
		for _, s := range rt.versions {
			clusterVersions[s.Version] = s
		}
	}
	versions := make([]int, 0, len(r.files[topic]))
	for v := range r.files[topic] {
		versions = append(versions, v)
	}
	sort.Ints(versions)
	for _, v := range versions {
		if cv, ok := clusterVersions[v]; ok && sameStored(cv, r.files[topic][v].schema) {
			continue
		}
		r.setAsideLocked(topic, v, "the cluster's schemas of this topic differ from this node's")
	}
}
