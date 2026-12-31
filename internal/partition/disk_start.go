package partition

import (
	"fmt"
	"os"
	"path/filepath"
)

// startSpace is what a partition writes when it is opened, before it takes any
// event: its stores begin new files, and entries missing from an index are
// added. It has been seen to be less.
const startSpace = 64 << 10

// CheckStartSpace writes and removes a small file in dataDir, and returns an
// error that says what to do if it cannot. A node on a full disk ends while it
// opens its stores, with whatever error the first of them meets; nothing on the
// disk is harmed by that, and it starts once there is some space.
func CheckStartSpace(dataDir string, partitions int) error {
	return checkStartSpace(dataDir, partitions, writeBallast)
}

func checkStartSpace(dataDir string, partitions int, write func(path string, size int64) error) error {
	size := int64(max(partitions, 1)) * startSpace
	probe := filepath.Join(dataDir, "start-space-probe")
	_ = os.Remove(probe) // of a node that was killed just then
	err := write(probe, size)
	_ = os.Remove(probe)
	if err == nil {
		return nil
	}
	left := "an unknown number of"
	if free, freeErr := diskFree(dataDir); freeErr == nil {
		left = fmt.Sprint(free)
	}
	advice := "free some space on its filesystem, and start the node again"
	ballast := filepath.Join(dataDir, BallastFile)
	if info, statErr := os.Stat(ballast); statErr == nil {
		advice = fmt.Sprintf("free some space on its filesystem, for example the %d bytes of %s, and start the node again", info.Size(), ballast)
	}
	return fmt.Errorf("the node cannot start: it needs to write %d bytes to %s, which has %s bytes free: %w; %s", size, dataDir, left, err, advice)
}
