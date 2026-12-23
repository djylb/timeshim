//go:build linux || openbsd

package timeshim

import (
	"time"

	"golang.org/x/sys/unix"
)

// CLOCK_BOOTTIME counts sleep on both systems.
func systemElapsed() (time.Duration, bool) {
	var ts unix.Timespec
	err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts)
	return time.Duration(ts.Nano()), err == nil
}
