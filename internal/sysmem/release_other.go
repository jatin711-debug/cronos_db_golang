//go:build !linux || !cgo

package sysmem

// ReleaseFree does nothing here: without cgo everything is on the Go heap, and
// other systems' allocators give memory back by themselves.
func ReleaseFree() bool { return false }
