package storage

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
)

// ServedSnapshotDir is the directory below a partition's data directory in
// which a node keeps, for as long as it sends a snapshot of the partition to
// another node, the files it sends (CheckpointCut.Link). Nothing in it belongs
// to the partition, and what a crash leaves in it is removed when the partition
// is opened again.
const ServedSnapshotDir = "snapshot-serving"

// linkFile is os.Link; tests replace it to stand for a filesystem without
// hard links.
var linkFile = os.Link

// LinkTo makes the cut log available in dest, which must be on the WAL's
// filesystem, and releases the cut. It returns the files and the last offset
// they hold. Where the filesystem has no hard links the files are copied as
// CopyTo does; the rules of Link for reading them hold either way.
func (c *CheckpointCut) LinkTo(dest string) ([]CheckpointFile, int64, error) {
	files, last, err := c.Link(dest)
	if err == nil {
		return files, last, nil
	}
	log.Printf("[WAL-%d] Copying the log, since its files cannot be linked: %v", c.w.partitionID, err)
	return c.CopyTo(dest)
}

// Link gives every file of the cut log a second name in dest, which must be on
// the WAL's filesystem, and releases the cut. If it fails, dest is left empty
// and the cut is still held.
//
// Unlike a copy that takes a moment however large the log is, and no space, so
// neither appends nor retention wait for it. The files remain the WAL's own,
// which goes on using them. Each is still what it was at the cut in its first
// Size bytes, and only there:
//   - appends add to the end of a file, so that it may now be longer;
//   - retention removes the WAL's name for a file, and the one in dest keeps
//     its content;
//   - a replica that discards a divergent tail cuts a segment short, and
//     replaces its index by another file. A segment cut short takes no more
//     appends, so one that lost part of what was cut stays shorter than Size.
//
// So a reader has to read exactly Size bytes of a file, and to give up when
// the file does not have them.
func (c *CheckpointCut) Link(dest string) (files []CheckpointFile, last int64, err error) {
	if !c.held {
		return nil, 0, fmt.Errorf("checkpoint cut was already copied or released")
	}
	dirs := []string{filepath.Join(dest, "segments"), filepath.Join(dest, "index")}
	defer func() {
		if err != nil {
			for _, dir := range dirs {
				_ = os.RemoveAll(dir)
			}
			return
		}
		c.Release()
	}()
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, 0, err
		}
	}
	files = make([]CheckpointFile, 0, len(c.files))
	for _, src := range c.files {
		kind := "segments"
		if src.IsIndex {
			kind = "index"
		}
		src.Path = filepath.Join(dest, kind, src.Filename)
		if err := linkFile(filepath.Join(c.w.dataDir, kind, src.Filename), src.Path); err != nil {
			return nil, 0, err
		}
		files = append(files, src)
	}
	return files, c.last, nil
}
