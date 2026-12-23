package timeshim

import (
	"syscall"
	"time"
	"unsafe"
)

// clockBoottime counts sleep.
const clockBoottime = 7

func systemElapsed() (time.Duration, bool) {
	var ts syscall.Timespec
	_, _, errno := syscall.RawSyscall(syscall.SYS_CLOCK_GETTIME, clockBoottime, uintptr(unsafe.Pointer(&ts)), 0)
	return time.Duration(ts.Nano()), errno == 0
}
