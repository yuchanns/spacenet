//go:build !linux && !darwin && !freebsd && !openbsd && !windows

package runtime

import "time"

var cpuTimeFallbackEpoch = time.Now()

func threadCPUTimeNS() int64 {
	return time.Since(cpuTimeFallbackEpoch).Nanoseconds()
}
