package timeshim

import (
	"encoding/binary"
	"math/bits"
	"syscall"
	"time"
)

// The kernel moves the boot time with every step of the wall clock, so the
// wall time since the boot counts sleep and no steps.
func systemElapsed() (time.Duration, bool) {
	boot, ok := bootTime()
	for ok {
		now := time.Now()
		var again time.Time
		if again, ok = bootTime(); ok && again.Equal(boot) {
			return now.Round(0).Sub(boot), true
		}
		boot = again // a step between the readings
	}
	return 0, false
}

func bootTime() (time.Time, bool) {
	s, err := syscall.Sysctl("kern.boottime")
	if err != nil {
		return time.Time{}, false
	}
	// A timeval: 64-bit seconds and a long. Sysctl cuts a trailing zero.
	tv := make([]byte, 16)
	copy(tv, s)
	usec := int64(binary.NativeEndian.Uint32(tv[8:]))
	if bits.UintSize == 64 {
		usec = int64(binary.NativeEndian.Uint64(tv[8:]))
	}
	return time.Unix(int64(binary.NativeEndian.Uint64(tv)), usec*1000), true
}
