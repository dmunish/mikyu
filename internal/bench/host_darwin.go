//go:build darwin

package bench

// rusageRSSUnit is getrusage's Maxrss unit in bytes on Darwin.
const rusageRSSUnit int64 = 1

// dropCache cannot evict the page cache on Darwin; it reports an unverified state.
func dropCache(string) (bool, error) { return false, nil }
