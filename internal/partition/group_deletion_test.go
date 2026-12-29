package partition

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A node stops leading while it deletes a group. The next leader may not know of
// the deletion, so it is no success.
func TestDeleteConsumerGroupWhileTheLeadershipMoves(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	t.Cleanup(func() { pm.StopAllPartitions() })
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ConsumerGroup.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}

	// The deletion waits for the dispatcher, after it has seen that this node
	// leads.
	held, release := make(chan struct{}), make(chan struct{})
	go func() {
		_, _ = p.Dispatcher.WithoutConsumers("other", func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	result := make(chan error, 1)
	go func() {
		_, err := p.DeleteConsumerGroup(context.Background(), "g")
		result <- err
	}()
	time.Sleep(200 * time.Millisecond)
	demoted := make(chan error, 1)
	go func() { demoted <- pm.DemoteFromLeader(0) }()
	for deadline := time.Now().Add(10 * time.Second); p.IsLeader() || p.replQuorum.Load() != nil; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("still leading")
		}
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrNotPartitionLeader) {
		t.Errorf("got %v, want %v", err, ErrNotPartitionLeader)
	}
	if err := <-demoted; err != nil {
		t.Error(err)
	}
}
