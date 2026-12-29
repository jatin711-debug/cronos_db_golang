package partition

import (
	"context"
	"errors"
	"fmt"

	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
)

var (
	// ErrGroupConnected is returned for the deletion of a consumer group that
	// has consumers.
	ErrGroupConnected = errors.New("the consumer group has consumers connected; stop them first")
	// ErrNotPartitionLeader is returned for what only a partition's leader does.
	ErrNotPartitionLeader = errors.New("this node does not lead the partition")
)

// HasConsumers reports whether consumers of a group are connected.
func (p *Partition) HasConsumers(group string) bool {
	if p.Dispatcher == nil {
		return false
	}
	connected, _ := p.Dispatcher.WithoutConsumers(group, func() error { return nil })
	return connected
}

// DeleteConsumerGroup deletes a consumer group and its progress on a partition
// that this node leads, and waits until the partition's replicas have deleted
// it too, or ctx ends. It returns the replicas that have not confirmed it by
// then: they are told as soon as they can be reached, but one that is elected
// before that brings the group back.
//
// Deleting a group again that is deleted already is no error, so that the
// caller can repeat the call until every replica has confirmed.
//
// It returns consumer.ErrGroupNotFound for a group the partition never had, and
// ErrNotPartitionLeader also when this node stopped leading meanwhile: the new
// leader may not have heard of the deletion.
func (p *Partition) DeleteConsumerGroup(ctx context.Context, group string) (unconfirmed []string, err error) {
	if !p.HoldStores() {
		return nil, fmt.Errorf("partition %d is closing", p.ID)
	}
	defer p.ReleaseStores()
	if !p.Decides() {
		return nil, ErrNotPartitionLeader
	}
	remove := func() error {
		err := p.ConsumerGroup.DeleteGroup(group)
		if errors.Is(err, consumer.ErrGroupNotFound) && p.ConsumerGroup.GroupDeleted(group) {
			return nil
		}
		return err
	}
	if p.Dispatcher != nil {
		// The dispatcher knows who is connected. The members in the group's
		// record can be left from a crash.
		connected, err := p.Dispatcher.WithoutConsumers(group, remove)
		if connected {
			return nil, ErrGroupConnected
		}
		if err != nil {
			return nil, err
		}
	} else if err := remove(); err != nil {
		return nil, err
	}
	if leader := p.replQuorum.Load(); leader != nil {
		return leader.WaitGroupDeletions(ctx, p.expectedFollowers), nil
	}
	if !p.Decides() {
		return nil, ErrNotPartitionLeader
	}
	return nil, nil
}
