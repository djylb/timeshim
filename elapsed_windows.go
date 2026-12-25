package timeshim

import (
	"math"
	"math/bits"
	"syscall"
	"time"
)

//nolint:gochecknoglobals // The address of a system function, looked up once.
var getTickCount64 = syscall.NewLazyDLL("kernel32.dll").NewProc("GetTickCount64")

// halfWidth is the size of a register that holds half of the count.
const halfWidth = 32

// The tick count includes sleep.
func systemElapsed() (time.Duration, bool) {
	low, high, _ := getTickCount64.Call()
	ms := uint64(low)
	if bits.UintSize == halfWidth {
		ms |= uint64(high) << halfWidth
	}
	if ms > math.MaxInt64/uint64(time.Millisecond) {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}
