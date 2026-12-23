package timeshim

import (
	"container/heap"
	"sync"
	"time"
)

const (
	// alarmCheck bounds how late an alarm notices that the machine slept or
	// that its wall clock was set, if nobody calls Wake.
	alarmCheck = time.Minute
	// After a long sleep many alarms can be due together. They start in
	// groups with a pause in between, which leaves room for other work:
	// 10 000 alarms start within a second.
	alarmBurst = 100
	alarmPause = 10 * time.Millisecond
)

// AlarmClock is a Clock that also calls functions at a wall time.
type AlarmClock interface {
	Clock
	// AtFunc calls f in its own goroutine, as AfterFunc does, once the wall
	// time is at or later, also if the machine slept or the wall clock was
	// set in between. A wall time that has been reached is due at once.
	AtFunc(at time.Time, f func()) Timer
	// Wake looks for due alarms now. Call it when the machine wakes up.
	Wake()
}

// Wall returns a view of c on which timers and deadlines follow the wall time
// of an AlarmClock: AfterFuncAt, ResetAt, NewTimerAt, WithDeadline and the
// others wait until that time is reached instead of a delay computed once. Use
// it for a deadline that is a wall time, not for a timeout or a retry, which
// would wait longer if the wall clock was set back. Any other clock is
// returned unchanged.
func Wall(c Clock) Clock {
	if _, ok := c.(wallView); ok {
		return c
	}
	if a, ok := c.(AlarmClock); ok {
		return wallView{a}
	}
	return c
}

// Wake calls the Wake method of an AlarmClock and does nothing on other clocks.
func Wake(c Clock) {
	if a, ok := c.(AlarmClock); ok {
		a.Wake()
	}
}

type wallView struct{ AlarmClock }

// Now is the time that alarms wait for. It has no monotonic reading, so that
// comparisons use the wall time.
func (w wallView) Now() time.Time {
	if a, ok := w.AlarmClock.(*Alarms); ok {
		return a.wallNow()
	}
	return w.AlarmClock.Now().Round(0)
}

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
// none. If the base's times have no monotonic reading, as in a testing/synctest
// bubble or on most Fake clocks, only its timers move it and the timer is set
// for the alarm alone.
//
// Due alarms start in the order of their times. If more than a hundred are due
// together, the rest follow in groups every ten milliseconds and can be stopped
// until they start.
//
// The zero value uses Real. An Alarms is safe for concurrent use and must not
// be copied after first use.
type Alarms struct {
	base Clock
	now  func() time.Time // nil: base.Now

	mu      sync.Mutex
	queue   alarmQueue
	seq     uint64
	timer   Timer // of the base clock
	backlog bool  // the timer is set for the next group of due alarms
}

// NewAlarms returns alarms on base, Real if nil. The function now, base.Now if
// nil, tells the wall time that alarms wait for. It must be safe for concurrent
// use and must not use the Alarms. If the time it tells is corrected, call Wake.
func NewAlarms(base Clock, now func() time.Time) *Alarms {
	return &Alarms{base: base, now: now}
}

// Now returns the base clock's time.
func (a *Alarms) Now() time.Time { return Or(a.base).Now() }

// AfterFunc delegates to the base clock.
func (a *Alarms) AfterFunc(d time.Duration, f func()) Timer { return Or(a.base).AfterFunc(d, f) }

// Elapsed returns the base clock's time including sleep, as [ElapsedClock].
func (a *Alarms) Elapsed() (time.Duration, bool) { return elapsedOf(Or(a.base)) }

// AtFunc calls f in its own goroutine once the wall time is at or later. The
// Timer's Reset(d) sets the alarm for the wall time d from now.
func (a *Alarms) AtFunc(at time.Time, f func()) Timer {
	t := &alarm{owner: a, f: f, index: -1}
	t.resetAt(at)
	return t
}

// Wake starts the alarms that are due, on the base clock too.
func (a *Alarms) Wake() {
	Wake(Or(a.base))
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checkLocked(false)
}

func (a *Alarms) wallNow() time.Time {
	if a.now != nil {
		return a.now().Round(0)
	}
	return a.Now().Round(0)
}

// onTimer runs when the shared timer fires.
func (a *Alarms) onTimer() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checkLocked(true)
}

// checkLocked starts the due alarms and sets the timer for the next one. Every
// change of the timer comes from here, so frequent changes of the earliest
// alarm cannot put the check off. Only the timer itself continues a backlog.
func (a *Alarms) checkLocked(timer bool) {
	if len(a.queue) > 0 && a.backlog && !timer {
		return
	}
	a.backlog = false
	if len(a.queue) > 0 {
		now := a.wallNow()
		for range alarmBurst {
			if len(a.queue) == 0 || a.queue[0].at.After(now) {
				break
			}
			if t, ok := heap.Pop(&a.queue).(*alarm); ok {
				a.start(t.f)
			}
		}
		if len(a.queue) > 0 {
			a.setLocked(a.queue[0].at.Sub(now))
			return
		}
	}
	if a.timer != nil {
		a.timer.Stop()
	}
}

// setLocked sets the timer for an alarm that is due in d.
func (a *Alarms) setLocked(d time.Duration) {
	base := direct(a)
	if d <= 0 {
		a.backlog, d = true, alarmPause
	} else if now := base.Now(); now != now.Round(0) {
		d = min(d, alarmCheck)
	}
	if a.timer == nil {
		a.timer = base.AfterFunc(d, a.onTimer)
	} else {
		a.timer.Reset(d)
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
		a.checkLocked(false)
	}
	return pending
}

func (t *alarm) Reset(d time.Duration) bool {
	a := t.owner
	a.mu.Lock()
	defer a.mu.Unlock()
	return t.setLocked(a.wallNow().Add(max(d, 0)))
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
		a.checkLocked(false)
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
