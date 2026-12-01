//go:build linux || darwin || freebsd || openbsd

package runtime

import "golang.org/x/sys/unix"

// threadCPUTimeNS returns the current OS thread's CPU time in nanoseconds
// using CLOCK_THREAD_CPUTIME_ID via golang.org/x/sys/unix.
func threadCPUTimeNS() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &ts); err != nil {
		return 0
	}
	return ts.Nano()
}
