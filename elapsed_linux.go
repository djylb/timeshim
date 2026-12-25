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
	//nolint:gosec // G103: the call writes the time to ts and keeps no pointer.
	_, _, errno := syscall.RawSyscall(syscall.SYS_CLOCK_GETTIME, clockBoottime, uintptr(unsafe.Pointer(&ts)), 0)
	return time.Duration(ts.Nano()), errno == 0
}
