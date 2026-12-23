package timeshim

import (
	"math/bits"
	"syscall"
	"time"
)

var getTickCount64 = syscall.NewLazyDLL("kernel32.dll").NewProc("GetTickCount64")

// The tick count includes sleep.
func systemElapsed() (time.Duration, bool) {
	low, high, _ := getTickCount64.Call()
	ms := uint64(low)
	if bits.UintSize == 32 {
		ms |= uint64(high) << 32
	}
	return time.Duration(ms) * time.Millisecond, true
}
