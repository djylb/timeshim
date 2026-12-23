package timeshim

import (
	"time"

	"golang.org/x/sys/unix"
)

// CLOCK_MONOTONIC_RAW counts sleep and is never adjusted.
func systemElapsed() (time.Duration, bool) {
	var ts unix.Timespec
	err := unix.ClockGettime(unix.CLOCK_MONOTONIC_RAW, &ts)
	return time.Duration(ts.Nano()), err == nil
}
