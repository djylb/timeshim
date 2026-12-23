package timeshim

import (
	"cmp"
	"container/heap"
	"maps"
	"slices"
	"sync"
	"time"
)

// alarmCheck bounds how late an alarm notices that the machine slept or that
// its wall clock was set, if nobody calls Wake.
const alarmCheck = time.Minute

// AlarmClock is a Clock that also calls functions at a wall time.
type AlarmClock interface {
	Clock
	// WallNow returns the wall time that alarms wait for. It can differ from
	// Now, and has no monotonic reading.
	WallNow() time.Time
	// AtFunc calls f in its own goroutine, as AfterFunc does, once WallNow is
	// at or later, also if the machine slept or the wall clock was set in
	// between. A time that has been reached is due at once: the call has then
	// started and cannot be stopped. The Timer's Reset(d) sets the alarm for
	// WallNow plus d, so it follows the wall clock too.
	AtFunc(at time.Time, f func()) Timer
	// Wake looks for due alarms now, on the clocks below and above too. Call
	// it when the machine wakes up.
	Wake()
	// OnWake calls f after each Wake, and after each correction of WallNow
	// that the clock knows of, until stop is called. A call under way may
	// still finish then. Alarms on top of the clock use it to follow.
	OnWake(f func()) (stop func())
}

// Wall returns a view of c on which timers and deadlines follow the wall time
// of an AlarmClock: AfterFuncAt, ResetAt, NewTimerAt, WithDeadline and the
// others wait until that time is reached instead of a delay computed once. Use
// it for a deadline that is a wall time, not for a timeout or a retry, which
// would wait longer if the wall clock was set back. Without the view these
// functions wait for an ordinary delay, on an AlarmClock too.
//
// A view of Real has Alarms of its own, so every call makes one more timer
// that checks once a minute, and Wake does not reach it: share one Alarms
// instead. Any other clock that is not an AlarmClock, such as a Fake, is
// returned unchanged, and its AfterFunc alone decides when a deadline is due.
func Wall(c Clock) Clock {
	switch c := c.(type) {
	case wallView:
		return c
	case AlarmClock:
		return wallView{c}
	case realClock:
		return wallView{NewAlarms(c, nil)}
	default:
		return c
	}
}

// Wake calls the Wake method of an AlarmClock and does nothing on other clocks.
func Wake(c Clock) {
	if a, ok := c.(AlarmClock); ok {
		a.Wake()
	}
}

// OnWake calls the OnWake method of an AlarmClock. On other clocks it does
// nothing, as they know of no change.
func OnWake(c Clock, f func()) func() {
	if a, ok := c.(AlarmClock); ok {
		return a.OnWake(f)
	}
	return func() {}
}

type wallView struct{ AlarmClock }

// Now is the time that alarms wait for. It has no monotonic reading, so that
// comparisons use the wall time.
func (w wallView) Now() time.Time { return w.WallNow().Round(0) }

func (w wallView) AfterFunc(d time.Duration, f func()) Timer {
	return w.AtFunc(w.Now().Add(d), f)
}

func (w wallView) Elapsed() (time.Duration, bool) { return elapsedOf(w.AlarmClock) }

// afterAt calls f once c reaches at, which is d from now.
func afterAt(c Clock, at time.Time, d time.Duration, f func()) Timer {
	if w, ok := c.(wallView); ok {
		return w.AtFunc(at, f)
	}
	return c.AfterFunc(d, f)
}

// direct returns the clock that times relative delays on c.
func direct(c Clock) Clock {
	for {
		a, ok := c.(*Alarms)
		if !ok {
			return c
		}
		c = Or(a.base)
	}
}

// Alarms adds alarms at a wall time to a base clock and is otherwise that
// clock. Timers of the system count a delay, on several systems without the
// time the machine sleeps, and know nothing of the wall clock being set.
// Alarms compares wall times instead. All its alarms share one timer of the
// base clock, set for the earliest alarm, but for a minute at most, so sleep
// and changes of the wall clock are noticed within a minute or by Wake. The
// timer never wakes a sleeping machine, and without pending alarms there is
// none. Over another AlarmClock, a Wake of that clock and its corrections reach
// the alarms too. On a Fake and in a testing/synctest bubble only timers move
// the time, and the timer is set for the alarm alone.
//
// Alarms that are due together start in the order of their times, each in its
// own goroutine; which of them runs first is up to the scheduler. On a Fake a
// due alarm runs in the next Advance, even one of 0, and Stop no longer
// prevents it.
//
// The zero value uses Real. An Alarms is safe for concurrent use and must not
// be copied after first use.
type Alarms struct {
	base Clock
	now  func() time.Time // nil: base.Now
	step time.Duration    // longest wait between two checks, 0: alarmCheck

	mu    sync.Mutex
	queue alarmQueue
	seq   uint64
	timer Timer // of the base clock, nil if no alarm is pending

	above  map[*func()]struct{} // set by OnWake
	unlink func()               // ends OnWake of the base, nil if not in use
}

// NewAlarms returns alarms on base, Real if nil. The function now, base.Now if
// nil, tells the wall time that alarms wait for. It must be safe for concurrent
// use and must not use the Alarms. If the time it tells is corrected, call Wake.
func NewAlarms(base Clock, now func() time.Time) *Alarms {
	return &Alarms{base: base, now: now}
}

// CheckEvery sets how long a change of the wall clock or a sleep may go
// unnoticed without a call of Wake, a minute if d is not positive. Call it
// before the first alarm. It returns a.
func (a *Alarms) CheckEvery(d time.Duration) *Alarms {
	a.step = max(d, 0)
	return a
}

// Now returns the base clock's time.
func (a *Alarms) Now() time.Time { return Or(a.base).Now() }

// AfterFunc delegates to the base clock.
func (a *Alarms) AfterFunc(d time.Duration, f func()) Timer { return Or(a.base).AfterFunc(d, f) }

// Elapsed returns the base clock's time including sleep, as [ElapsedClock].
func (a *Alarms) Elapsed() (time.Duration, bool) { return elapsedOf(Or(a.base)) }

// AtFunc calls f in its own goroutine once WallNow is at or later, as described
// for [AlarmClock].
func (a *Alarms) AtFunc(at time.Time, f func()) Timer {
	t := &alarm{owner: a, f: f, index: -1}
	t.resetAt(at)
	return t
}

// Wake starts the alarms that are due, on the clocks below and above too.
func (a *Alarms) Wake() {
	a.mu.Lock()
	linked := a.unlink != nil
	a.mu.Unlock()
	Wake(Or(a.base))
	if !linked { // otherwise the base has called woken
		a.woken()
	}
}

// OnWake calls f after each Wake until the function it returns is called.
func (a *Alarms) OnWake(f func()) func() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.above == nil {
		a.above = make(map[*func()]struct{})
	}
	key := &f
	a.above[key] = struct{}{}
	a.linkLocked()
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.above, key)
		a.linkLocked()
	}
}

func (a *Alarms) woken() {
	a.mu.Lock()
	a.checkLocked()
	above := slices.Collect(maps.Keys(a.above))
	a.mu.Unlock()
	for _, f := range above {
		(*f)()
	}
}

// linkLocked follows the base while an alarm or a clock above needs it, so
// that an idle Alarms is not kept alive by its base. Locks are taken from the
// top down, and calls from below run without the lock of the clock below.
func (a *Alarms) linkLocked() {
	base, ok := Or(a.base).(AlarmClock)
	if !ok {
		return
	}
	if len(a.queue) == 0 && len(a.above) == 0 {
		if a.unlink != nil {
			a.unlink()
			a.unlink = nil
		}
	} else if a.unlink == nil {
		a.unlink = base.OnWake(a.woken)
	}
}

// WallNow returns the wall time that alarms wait for.
func (a *Alarms) WallNow() time.Time {
	if a.now != nil {
		return a.now().Round(0)
	}
	return a.Now().Round(0)
}

func (a *Alarms) check() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checkLocked()
}

// checkLocked starts the due alarms and sets the timer for the next one.
func (a *Alarms) checkLocked() {
	var now time.Time
	if len(a.queue) > 0 {
		now = a.WallNow()
	}
	for len(a.queue) > 0 && !a.queue[0].at.After(now) {
		if t, ok := heap.Pop(&a.queue).(*alarm); ok {
			a.start(t.f)
		}
	}
	a.linkLocked()
	if len(a.queue) > 0 {
		a.setLocked(a.queue[0].at.Sub(now))
	} else if a.timer != nil {
		a.timer.Stop()
		// A timer made in a synctest bubble must not be used outside it.
		a.timer = nil
	}
}

// setLocked sets the timer for an alarm that is due in d.
func (a *Alarms) setLocked(d time.Duration) {
	base := direct(a)
	if !movedByTimers(base) {
		d = min(d, cmp.Or(a.step, alarmCheck))
	}
	if a.timer == nil {
		a.timer = base.AfterFunc(d, a.check)
	} else {
		a.timer.Reset(d)
	}
}

// movedByTimers reports whether c's time moves only as its timers do. A Now
// without a monotonic reading does not show that, as clocks may strip it.
func movedByTimers(c Clock) bool {
	switch c := c.(type) {
	case *Fake:
		return true
	case realClock:
		return !monotonic(c.Now()) // in a testing/synctest bubble
	default:
		return false
	}
}

// start runs f as an expired timer of the base clock. On Real it starts the
// goroutine itself, as timers of equal delay have no order.
func (a *Alarms) start(f func()) {
	base := direct(a)
	if _, ok := base.(realClock); ok {
		go f()
		return
	}
	base.AfterFunc(0, f)
}

// alarm is the Timer of one alarm. Its owner's lock guards all but f.
type alarm struct {
	owner *Alarms
	f     func()
	at    time.Time
	seq   uint64 // orders alarms of the same time as they were set
	index int    // in the queue, -1 if not pending
}

func (t *alarm) Stop() bool {
	a := t.owner
	a.mu.Lock()
	defer a.mu.Unlock()
	pending, first := t.removeLocked()
	if first {
		a.checkLocked()
	}
	return pending
}

func (t *alarm) Reset(d time.Duration) bool {
	a := t.owner
	a.mu.Lock()
	defer a.mu.Unlock()
	return t.setLocked(a.WallNow().Add(max(d, 0)))
}

func (t *alarm) resetAt(at time.Time) bool {
	a := t.owner
	a.mu.Lock()
	defer a.mu.Unlock()
	return t.setLocked(at.Round(0))
}

func (t *alarm) setLocked(at time.Time) bool {
	a := t.owner
	pending, first := t.removeLocked()
	a.seq++
	t.at, t.seq = at, a.seq
	heap.Push(&a.queue, t)
	if first || t.index == 0 {
		a.checkLocked()
	}
	return pending
}

// removeLocked reports whether t was pending and whether it was the first.
func (t *alarm) removeLocked() (bool, bool) {
	i := t.index
	if i < 0 {
		return false, false
	}
	heap.Remove(&t.owner.queue, i)
	return true, i == 0
}

type alarmQueue []*alarm

func (q *alarmQueue) Len() int { return len(*q) }

func (q *alarmQueue) Less(i, j int) bool {
	x, y := (*q)[i], (*q)[j]
	if c := x.at.Compare(y.at); c != 0 {
		return c < 0
	}
	return x.seq < y.seq
}

func (q *alarmQueue) Swap(i, j int) {
	s := *q
	s[i], s[j] = s[j], s[i]
	s[i].index, s[j].index = i, j
}

func (q *alarmQueue) Push(x any) {
	if t, ok := x.(*alarm); ok {
		t.index = len(*q)
		*q = append(*q, t)
	}
}

func (q *alarmQueue) Pop() any {
	last := len(*q) - 1
	t := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	t.index = -1
	return t
}
