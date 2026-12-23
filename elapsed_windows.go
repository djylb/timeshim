package timeshim

import (
	"time"

	"golang.org/x/sys/windows"
)

// The tick count includes sleep.
func systemElapsed() (time.Duration, bool) { return windows.DurationSinceBoot(), true }
