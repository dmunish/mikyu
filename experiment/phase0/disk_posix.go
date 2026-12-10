//go:build linux || darwin

package main

import "golang.org/x/sys/unix"

// freeBytes reports the bytes free to this user on dir's filesystem, or -1 when unknown.
func freeBytes(dir string) int64 {
	var st unix.Statfs_t
	if unix.Statfs(dir, &st) != nil {
		return -1
	}
	return int64(st.Bavail) * int64(st.Bsize)
}
