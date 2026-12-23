package timeshim

import (
	"syscall"
	"time"
	"unsafe"
)

// clockMonotonicRaw counts sleep and is never adjusted.
const clockMonotonicRaw = 4

func systemElapsed() (time.Duration, bool) {
	var ts syscall.Timespec
	_, _, errno := libcCall(clockGettimeAddr, clockMonotonicRaw, uintptr(unsafe.Pointer(&ts)), 0)
	return time.Duration(ts.Nano()), errno == 0
}

// clockGettimeAddr is the address of the jump to clock_gettime of libSystem,
// set in elapsed_darwin.s. The system has no stable system calls.
var clockGettimeAddr uintptr

//go:cgo_import_dynamic libc_clock_gettime clock_gettime "/usr/lib/libSystem.B.dylib"

//go:linkname libcCall syscall.syscall
func libcCall(fn, a1, a2, a3 uintptr) (r1, r2 uintptr, err syscall.Errno)
