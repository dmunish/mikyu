//go:build windows

package manager

import "golang.org/x/sys/windows"

// diskSpace reports the bytes free to this process and the size of the volume holding dir; zeros when unknown.
func diskSpace(dir string) (free, total int64) {
	path, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0
	}
	var avail, size, all uint64
	if err := windows.GetDiskFreeSpaceEx(path, &avail, &size, &all); err != nil {
		return 0, 0
	}
	return int64(avail), int64(size)
}
