//go:build windows

package main

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var procGetProcessMemoryInfo = windows.NewLazySystemDLL("psapi.dll").NewProc("GetProcessMemoryInfo")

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

// readUsage reads GetProcessTimes and the peak working set; a failed call leaves its fields zero.
func readUsage() usage {
	var u usage
	h := windows.CurrentProcess()
	var created, exited, kernel, user windows.Filetime
	if windows.GetProcessTimes(h, &created, &exited, &kernel, &user) == nil {
		u.UserS = filetimeSeconds(user)
		u.SysS = filetimeSeconds(kernel)
	}
	var pmc processMemoryCounters
	pmc.cb = uint32(unsafe.Sizeof(pmc))
	r, _, _ := syscall.SyscallN(procGetProcessMemoryInfo.Addr(), uintptr(h), uintptr(unsafe.Pointer(&pmc)), uintptr(pmc.cb))
	if r != 0 {
		u.PeakRSSBytes = int64(pmc.PeakWorkingSetSize)
	}
	return u
}

// filetimeSeconds converts a FILETIME duration in 100-ns units to seconds.
func filetimeSeconds(ft windows.Filetime) float64 {
	return float64(int64(ft.HighDateTime)<<32|int64(ft.LowDateTime)) / 1e7
}
