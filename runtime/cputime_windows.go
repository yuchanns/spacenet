//go:build windows

package runtime

import (
	"syscall"
	"unsafe"
)

var (
	modKernel32          = syscall.NewLazyDLL("kernel32.dll")
	procGetCurrentThread = modKernel32.NewProc("GetCurrentThread")
	procGetThreadTimes   = modKernel32.NewProc("GetThreadTimes")
)

// threadCPUTimeNS returns the current OS thread's CPU time (kernel + user) in nanoseconds.
// Uses stdlib syscall rather than golang.org/x/sys/windows (which does not wrap
// GetThreadTimes and would transitively pull stdlib net/netip into core).
func threadCPUTimeNS() int64 {
	h, _, _ := procGetCurrentThread.Call()
	var creation, exit, kernel, user syscall.Filetime
	r, _, _ := procGetThreadTimes.Call(
		h,
		uintptr(unsafe.Pointer(&creation)),
		uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernel)),
		uintptr(unsafe.Pointer(&user)),
	)
	if r == 0 {
		return 0
	}
	k := (int64(kernel.HighDateTime) << 32) | int64(kernel.LowDateTime)
	u := (int64(user.HighDateTime) << 32) | int64(user.LowDateTime)
	return (k + u) * 100
}
