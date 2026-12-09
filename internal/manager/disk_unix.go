//go:build linux || darwin || freebsd

package manager

import "golang.org/x/sys/unix"

// diskSpace reports the bytes free to this process and the size of the filesystem holding dir; zeros when unknown.
func diskSpace(dir string) (free, total int64) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0
	}
	bsize := uint64(st.Bsize)
	return int64(uint64(st.Bavail) * bsize), int64(uint64(st.Blocks) * bsize)
}
