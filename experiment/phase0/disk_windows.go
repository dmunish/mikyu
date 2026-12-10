//go:build windows

package main

import "golang.org/x/sys/windows"

// freeBytes reports the bytes free to this user on dir's volume, or -1 when unknown.
func freeBytes(dir string) int64 {
	p, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return -1
	}
	var free, total, totalFree uint64
	if windows.GetDiskFreeSpaceEx(p, &free, &total, &totalFree) != nil {
		return -1
	}
	return int64(free)
}
