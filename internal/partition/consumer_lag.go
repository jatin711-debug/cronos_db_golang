package partition

// ConsumerLag returns how many entries of the log a consumer group has not
// finished with, given the offset it has committed.
//
// A committed offset is the next one the group needs, not the last one it has
// finished with, and is negative for a group that has committed nothing.
// Entries that have been removed from the start of the log are not waiting for
// anyone.
func (p *Partition) ConsumerLag(committed int64) int64 {
	if p.Wal == nil {
		return 0
	}
	next := p.Wal.GetNextOffset()
	return max(next-max(committed, p.Wal.GetFirstOffset()), 0)
}
