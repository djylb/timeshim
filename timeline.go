package timeshim

import (
	"sync/atomic"
	"time"
)

// timelineCheck is how often a Timeline looks for sleep, and the least sleep
// it counts, which is more than two clocks of the system drift apart between
// checks.
const timelineCheck = time.Second

// Timeline tells time that advances with the time that passes, sleep included,
// and that changes of the wall clock do not move. It serves ages, idle times
// and leases on paths that read it often: a reading costs one of the clock,
// and sleep is looked for once a second, so it is counted at most a second
// after waking. Sleep is counted if the clock is an [ElapsedClock] and has a
// reading. A Timeline is safe for concurrent use.
type Timeline struct {
	clock   Clock
	local   func() time.Time // set if Now of the clock is corrected
	origin  time.Time
	start   time.Duration // the clock's elapsed time at origin
	counted bool
	checked atomic.Int64 // time awake at the last check
	slept   atomic.Int64
}

// NewTimeline returns a timeline that begins at c's current time.
func NewTimeline(c Clock) *Timeline {
	t := &Timeline{clock: c}
	if l, ok := c.(interface{ Local() time.Time }); ok {
		t.local = l.Local // the uncorrected time of a wallclock.Clock
	}
	t.start, t.counted = elapsedOf(c)
	t.origin = t.read()
	return t
}

func (t *Timeline) read() time.Time {
	if t.local != nil {
		return t.local()
	}
	return t.clock.Now()
}

// Origin returns the time the timeline began at.
func (t *Timeline) Origin() time.Time { return t.origin }

// Now returns the origin plus the time that has passed since.
func (t *Timeline) Now() time.Time { return t.at(t.read()) }

// At is Now for a reading of the clock's Now that the caller already has. A
// clock that corrects its time, such as a wallclock.Clock, is read again.
func (t *Timeline) At(now time.Time) time.Time {
	if t.local != nil {
		now = t.local()
	}
	return t.at(now)
}

func (t *Timeline) at(now time.Time) time.Time {
	awake := now.Sub(t.origin)
	if t.counted {
		if last := t.checked.Load(); int64(awake)-last >= int64(timelineCheck) && t.checked.CompareAndSwap(last, int64(awake)) {
			t.countSleep()
		}
	}
	return t.origin.Add(awake + time.Duration(t.slept.Load()))
}

// countSleep reads the elapsed time first: a delay before the second reading
// makes the sleep look shorter, which the next check makes good, never longer.
func (t *Timeline) countSleep() {
	elapsed, ok := elapsedOf(t.clock)
	if !ok {
		return
	}
	slept := int64(elapsed - t.start - t.read().Sub(t.origin))
	for {
		old := t.slept.Load()
		if slept-old < int64(timelineCheck) || t.slept.CompareAndSwap(old, slept) {
			return
		}
	}
}
