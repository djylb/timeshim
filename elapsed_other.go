//go:build !linux && !darwin && !openbsd && !windows

package timeshim

import "time"

func systemElapsed() (time.Duration, bool) { return 0, false }
