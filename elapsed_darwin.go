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
	//nolint:gosec // G103: the call writes the time to ts and keeps no pointer.
	_, _, errno := libcCall(clockGettimeAddr, clockMonotonicRaw, uintptr(unsafe.Pointer(&ts)), 0)
	return time.Duration(ts.Nano()), errno == 0
}

// clockGettimeAddr is the address of the jump to clock_gettime of libSystem,
// set in elapsed_darwin.s. The system has no stable system calls.
//
//nolint:gochecknoglobals // The linker fills it in.
var clockGettimeAddr uintptr

//go:cgo_import_dynamic libc_clock_gettime clock_gettime "/usr/lib/libSystem.B.dylib"

// libcCall takes the address of the function and its three arguments.
//
//go:linkname libcCall syscall.syscall
func libcCall(_, _, _, _ uintptr) (r1, r2 uintptr, err syscall.Errno)
