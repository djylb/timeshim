package timeshim

import "time"

// ElapsedClock is a Clock that also measures the time that passes while the
// machine sleeps. The monotonic readings of the time package stand still
// during sleep on several systems, so neither they nor timers count it there.
type ElapsedClock interface {
	Clock
	// Elapsed returns the time since a fixed but arbitrary moment,
	// including sleep and unaffected by changes of the wall clock. The
	// moment can differ between processes, so only differences between
	// readings of one process have a meaning. Readings may advance in
	// steps of some milliseconds. It reports false if the clock cannot
	// tell.
	Elapsed() (time.Duration, bool)
}

// Elapsed reports the system's time including sleep. It is available on
// Linux, Android, macOS, iOS, OpenBSD and Windows, where it advances in steps
// of about 16 milliseconds. In a testing/synctest bubble it reports false,
// since the bubble's Now already tells all time that passes.
func (realClock) Elapsed() (time.Duration, bool) {
	// Only a bubble's virtual time lacks a monotonic reading (and wall
	// time beyond the range in which the time package can carry one).
	if monotonic(time.Now()) {
		return systemElapsed()
	}
	return 0, false
}

// monotonic reports whether t has a monotonic reading.
func monotonic(t time.Time) bool { return t != t.Round(0) }

func elapsedOf(c Clock) (time.Duration, bool) {
	if e, ok := c.(ElapsedClock); ok {
		return e.Elapsed()
	}
	return 0, false
}
