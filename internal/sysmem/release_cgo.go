//go:build linux && cgo

package sysmem

/*
#include <stddef.h>

// Weak, as musl does not have it.
extern int malloc_trim(size_t pad) __attribute__((weak));

static int release_free(void) { return malloc_trim ? malloc_trim(0) : 0; }
*/
import "C"

// ReleaseFree gives memory that the C allocator keeps for reuse back to the
// system. It reports whether there was any.
//
// Built with cgo, Pebble takes the blocks of its cache from the C allocator.
// glibc keeps what is freed between blocks that are still in use, and it does so
// for each of its arenas, up to eight for each CPU. The scan for expired message
// IDs reads every block once an hour, on other threads each time, and left some
// more in another arena: a node with a 48 MiB cache held 13 MiB more after each.
func ReleaseFree() bool { return C.release_free() != 0 }
