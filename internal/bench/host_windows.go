//go:build windows

package bench

import (
	"syscall"
	"unsafe"
)

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	psapi    = syscall.NewLazyDLL("psapi.dll")

	procGetCurrentProcess    = kernel32.NewProc("GetCurrentProcess")
	procGetProcessTimes      = kernel32.NewProc("GetProcessTimes")
	procGetProcessMemoryInfo = psapi.NewProc("GetProcessMemoryInfo")
)

// processMemoryCounters mirrors the Win32 PROCESS_MEMORY_COUNTERS structure.
type processMemoryCounters struct {
	cb                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

// windowsFiletime mirrors the Win32 FILETIME structure: 64-bit 100-ns units.
type windowsFiletime struct {
	LowDateTime  uint32
	HighDateTime uint32
}

func (ft windowsFiletime) seconds() float64 {
	return float64(int64(ft.HighDateTime)<<32|int64(ft.LowDateTime)) / 1e7
}

// readPlatform reads cumulative CPU time and the peak working set through Win32.
func readPlatform() HostStats {
	return HostStats{CPUSeconds: windowsCPUSeconds(), PeakRSSBytes: windowsPeakWorkingSet()}
}

// dropCache cannot evict the page cache on Windows; it reports an unverified state.
func dropCache(string) (bool, error) { return false, nil }

// windowsPeakWorkingSet reports the largest working set the process has reached, in bytes.
func windowsPeakWorkingSet() int64 {
	h, _, _ := procGetCurrentProcess.Call()
	var pmc processMemoryCounters
	pmc.cb = uint32(unsafe.Sizeof(pmc))
	r, _, _ := syscall.SyscallN(procGetProcessMemoryInfo.Addr(), h, uintptr(unsafe.Pointer(&pmc)), uintptr(pmc.cb))
	if r == 0 {
		return 0
	}
	return int64(pmc.PeakWorkingSetSize)
}

// windowsCPUSeconds reports cumulative user plus kernel CPU seconds.
func windowsCPUSeconds() float64 {
	h, _, _ := procGetCurrentProcess.Call()
	var creation, exit, kern, usr windowsFiletime
	r, _, _ := syscall.SyscallN(procGetProcessTimes.Addr(), h,
		uintptr(unsafe.Pointer(&creation)),
		uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kern)),
		uintptr(unsafe.Pointer(&usr)),
	)
	if r == 0 {
		return 0
	}
	return usr.seconds() + kern.seconds()
}
