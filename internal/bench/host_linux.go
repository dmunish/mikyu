//go:build linux

package bench

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// rusageRSSUnit is getrusage's Maxrss unit in bytes on Linux.
const rusageRSSUnit int64 = 1024

// dropCache evicts the page cache for every file under dir and reports whether a reread faulted.
func dropCache(dir string) (bool, error) {
	largest, err := dropFiles(dir)
	if err != nil {
		return false, err
	}
	if largest == "" {
		return false, nil
	}
	before, err := procMajorFaults()
	if err != nil {
		return false, nil
	}
	if err := readAndDiscard(largest); err != nil {
		return false, err
	}
	after, err := procMajorFaults()
	if err != nil {
		return false, nil
	}
	return after > before, nil
}

// dropFiles fadvises every file under dir and returns the largest one.
func dropFiles(dir string) (string, error) {
	var largest string
	var largestSize int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.Size() > largestSize {
			largest, largestSize = path, info.Size()
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		adviseErr := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
		_ = f.Close()
		return adviseErr
	})
	return largest, err
}

// readAndDiscard reads a file once into a reused buffer to force a cache miss.
func readAndDiscard(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, 64<<10)
	for {
		if _, err := f.Read(buf); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// procMajorFaults reads the process's cumulative major page faults from /proc/self/stat.
func procMajorFaults() (int64, error) {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, err
	}
	closing := strings.LastIndexByte(string(data), ')')
	if closing < 0 || closing+2 >= len(data) {
		return 0, io.ErrUnexpectedEOF
	}
	fields := strings.Fields(string(data)[closing+2:])
	if len(fields) < 10 {
		return 0, io.ErrUnexpectedEOF
	}
	return strconv.ParseInt(fields[9], 10, 64)
}
