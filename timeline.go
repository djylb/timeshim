package timeshim

import (
	"sync/atomic"
	"time"
)

// timelineCheck is how often a Timeline looks for sleep, and the least growth
// of the time asleep that it counts. That time is a difference of two clocks
// since the origin, so it holds the coarse steps of their readings and all
// drift between them since then. The steps stay below this limit. Systems run
// both clocks at one rate; if they did not, the drift would be counted in
// steps of this size, which keeps to the elapsed time.
const timelineCheck = time.Second

// Timeline tells time that advances with the time that passes, sleep included,
// and that changes of the wall clock do not move. It serves ages, idle times
// and leases on paths that read it often: a reading costs one of the clock,
// and sleep is looked for once a second, so it is counted at most a second
// after waking. Sleep is counted if the clock is an [ElapsedClock] and has a
// reading.
//
// The clock's Now must carry a monotonic reading, as that of Real does, or the
// clock must have a method Local() time.Time that returns such a time, as a
// wallclock.Clock does. Otherwise changes of the wall clock move the timeline.
// Alarms and views made by Wall are seen through to the clock below them. A
// Timeline is safe for concurrent use.
type Timeline struct {
	clock   Clock
	read    func() time.Time // the time below any correction
	origin  time.Time
	start   time.Duration // the clock's elapsed time at origin
	counted bool
	reread  bool         // Now of the given clock is another time than read
	checked atomic.Int64 // time awake at the last check
	slept   atomic.Int64
}

// NewTimeline returns a timeline that begins at c's current time.
func NewTimeline(c Clock) *Timeline {
	view, reread := c.(wallView)
	if reread {
		c = view.AlarmClock
	}
	c = direct(c)
	t := &Timeline{clock: c, read: c.Now, reread: reread}
	if l, ok := c.(interface{ Local() time.Time }); ok {
		t.read, t.reread = l.Local, true
	}
	// A delay between the readings must not look like sleep.
	t.origin = t.read()
	t.start, t.counted = elapsedOf(c)
	return t
}

// Origin returns the time the timeline began at.
func (t *Timeline) Origin() time.Time { return t.origin }

// Now returns the origin plus the time that has passed since.
func (t *Timeline) Now() time.Time { return t.at(t.read()) }

// Check is Now, but looks for sleep at once. Use it where a time that lacks the
// last sleep for a second would do harm: to compare with another clock, or as
// the time of an [Alarms], which reads it when the machine wakes up.
func (t *Timeline) Check() time.Time {
	if t.counted {
		t.countSleep()
	}
	return t.Now()
}

// At is Now for a reading of the clock's Now that the caller already has. A
// clock whose Now follows the wall clock, such as a wallclock.Clock or a view
// made by Wall, is read again.
func (t *Timeline) At(now time.Time) time.Time {
	if t.reread {
		now = t.read()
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
