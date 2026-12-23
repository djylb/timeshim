package timeshim_test

import (
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

var _ timeshim.ElapsedClock = timeshim.Real

func TestRealElapsed(t *testing.T) {
	last, ok := timeshim.Real.Elapsed()
	switch runtime.GOOS {
	case "linux", "android", "darwin", "ios", "openbsd", "windows":
		if !ok {
			t.Fatal("no reading that counts sleep")
		}
	default:
		if ok {
			t.Fatal("unexpected reading")
		}
		return
	}
	first := last
	for range 10_000 {
		now, ok := timeshim.Real.Elapsed()
		if !ok || now < last {
			t.Fatalf("reading (%v, %v) after %v", now, ok, last)
		}
		last = now
	}

	// The clock runs while a timer does. A sleep of the machine can only
	// add to it, so there is no upper bound to check. Half the wait leaves
	// room for readings that advance in steps of about 16 ms.
	const wait = 100 * time.Millisecond
	time.Sleep(wait)
	if now, _ := timeshim.Real.Elapsed(); now-first < wait/2 {
		t.Fatalf("elapsed %v over a wait of %v", now-first, wait)
	}
}

func TestElapsedInBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if at, ok := timeshim.Real.Elapsed(); ok {
			t.Fatalf("reading %v in a bubble of virtual time", at)
		}
	})
}
