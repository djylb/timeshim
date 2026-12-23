package timeshim_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

var alarmStart = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

// device is a system clock whose wall time moves apart from its timers when
// the machine sleeps or somebody sets the clock. Its readings are monotonic
// ones, as those of a system.
type device struct {
	*timeshim.Fake
	moved time.Duration
	slept time.Duration
}

func newDevice() *device { return &device{Fake: timeshim.NewFake(time.Now())} }

func (d *device) Now() time.Time { return d.Fake.Now().Add(d.moved) }

func (d *device) Elapsed() (time.Duration, bool) {
	return d.Fake.Now().Sub(time.Unix(0, 0)) + d.slept, true
}

func (d *device) sleep(t time.Duration) {
	d.moved += t
	d.slept += t
}

func checkPending(t *testing.T, f *timeshim.Fake, want int) {
	t.Helper()
	if got := f.Pending(); got != want {
		t.Fatalf("%d timers pending, want %d", got, want)
	}
}

func TestAlarmAfterSleep(t *testing.T) {
	for _, wake := range []bool{false, true} {
		d := newDevice()
		a := timeshim.NewAlarms(d, nil)
		fired := false
		a.AtFunc(d.Now().Add(9*time.Hour), func() { fired = true })
		d.Advance(30 * time.Second)
		d.sleep(8 * time.Hour)
		d.Advance(5 * time.Minute)
		if fired {
			t.Fatal("fired before its time")
		}
		d.sleep(time.Hour)
		if wake {
			timeshim.Wake(a)
			d.Advance(0)
		} else {
			d.Advance(time.Minute)
		}
		if !fired {
			t.Fatalf("not fired after sleep, woken %v", wake)
		}
		checkPending(t, d.Fake, 0)
	}
}

func TestAlarmFollowsWallClock(t *testing.T) {
	d := newDevice()
	a := timeshim.NewAlarms(d, nil)
	fired := 0
	at := d.Now().Add(time.Hour)
	a.AtFunc(at, func() { fired++ })
	d.moved = -30 * time.Minute
	d.Advance(89 * time.Minute)
	if fired != 0 {
		t.Fatal("fired early after the clock was set back")
	}
	d.Advance(time.Minute)
	if fired != 1 {
		t.Fatal("not fired at its wall time")
	}

	a.AtFunc(d.Now().Add(time.Hour), func() { fired++ })
	d.moved += time.Hour
	d.Advance(time.Minute)
	if fired != 2 {
		t.Fatal("not fired within a minute after the clock was set forward")
	}
}

// The check and the alarm use one timer, and only while an alarm is pending.
func TestAlarmTimer(t *testing.T) {
	d := newDevice()
	a := timeshim.NewAlarms(d, nil)
	checkPending(t, d.Fake, 0)
	now := d.Fake.Now()
	late := a.AtFunc(now.Add(time.Hour), func() {})
	soon := a.AtFunc(now.Add(time.Second), func() {})
	for _, want := range []time.Time{now.Add(time.Second), now.Add(time.Minute)} {
		if got := d.Deadlines(); len(got) != 1 || !got[0].Equal(want) {
			t.Fatalf("timers at %v, want one at %v", got, want)
		}
		soon.Stop()
	}
	if !late.Stop() || late.Stop() {
		t.Fatal("Stop reports the wrong state")
	}
	checkPending(t, d.Fake, 0)

	// Time that only timers move needs no check.
	f := timeshim.NewFake(alarmStart)
	timeshim.NewAlarms(f, nil).AtFunc(alarmStart.Add(time.Hour), func() {})
	if at, ok := f.Next(); !ok || !at.Equal(alarmStart.Add(time.Hour)) {
		t.Fatalf("timer at %v", at)
	}
}

func TestManyAlarms(t *testing.T) {
	const count = 10_000
	d := newDevice()
	a := timeshim.NewAlarms(d, nil)
	var started []int
	timers := make([]timeshim.Timer, count)
	begin := d.Now().Add(time.Hour)
	for i := range count {
		// Set them out of order; 7919 is prime to count.
		n := i * 7919 % count
		timers[n] = a.AtFunc(begin.Add(time.Duration(n/2)*time.Second), func() { started = append(started, n) })
	}
	checkPending(t, d.Fake, 1)
	const due = count - 2 // all but the last pair
	d.sleep(time.Hour + (due/2-1)*time.Second)
	a.Wake()
	if timers[0].Stop() || !timers[count-1].Stop() {
		t.Fatal("Stop must prevent exactly the alarms that have not started")
	}
	d.Advance(0)
	if len(started) != due {
		t.Fatalf("%d alarms started, want %d", len(started), due)
	}
	d.Advance(time.Second)
	if len(started) != count-1 {
		t.Fatalf("%d alarms started, want %d", len(started), count-1)
	}
	if !slices.IsSortedFunc(started, func(x, y int) int { return x/2 - y/2 }) {
		t.Fatal("alarms started out of order")
	}
	checkPending(t, d.Fake, 0)
}

// A Stop or Reset that reports a pending alarm has prevented that call, and
// otherwise the call takes place.
func TestAlarmStopRace(t *testing.T) {
	var ahead atomic.Int64
	a := timeshim.NewAlarms(nil, func() time.Time { return alarmStart.Add(time.Duration(ahead.Load())) })
	for i := range 2000 {
		ahead.Store(0)
		calls := make(chan struct{}, 2)
		timer := a.AtFunc(alarmStart.Add(time.Hour), func() { calls <- struct{}{} })
		woke := make(chan struct{})
		go func() {
			defer close(woke)
			ahead.Store(int64(2 * time.Hour))
			a.Wake()
		}()
		want := 1
		if i%2 == 0 {
			if timer.Stop() {
				want = 0
			}
		} else if !timer.Reset(0) {
			want = 2
		}
		<-woke
		for range want {
			<-calls
		}
		if timer.Stop() {
			t.Fatal("still pending after its call")
		}
		select {
		case <-calls:
			t.Fatal("called although prevented")
		default:
		}
	}
}

func TestAlarmReset(t *testing.T) {
	d := newDevice()
	a := timeshim.NewAlarms(d, nil)
	fired := 0
	timer := a.AtFunc(d.Now().Add(time.Minute), func() { fired++ })
	if !timer.Reset(time.Hour) {
		t.Fatal("not pending before its time")
	}
	d.Advance(59 * time.Minute)
	if fired != 0 {
		t.Fatal("fired at the former time")
	}
	d.Advance(time.Minute)
	if fired != 1 || timer.Reset(-1) {
		t.Fatalf("fired %d times, want once and not pending", fired)
	}
	d.Advance(0)
	if fired != 2 {
		t.Fatal("a negative delay must be due at once")
	}
	if timeshim.ResetAt(timeshim.Wall(a), timer, d.Now().Add(time.Hour)) || !timer.Stop() {
		t.Fatal("ResetAt after the call must report false and set the alarm")
	}
}

func TestWallView(t *testing.T) {
	d := newDevice()
	a := timeshim.NewAlarms(d, nil)
	wall := timeshim.Wall(a)
	if timeshim.Wall(wall) != wall {
		t.Fatal("a view of the view differs")
	}
	at := d.Now().Add(time.Hour)
	called := false
	timeshim.AfterFuncAt(wall, at, func() { called = true })
	timer := timeshim.NewTimerAt(wall, at.Add(-time.Minute))
	if !timer.ResetAt(at) {
		t.Fatal("the timer was not pending")
	}
	cause := os.ErrDeadlineExceeded
	ctx, cancel := timeshim.WithDeadlineCause(t.Context(), wall, at, cause)
	defer cancel()
	ordinary := timeshim.NewTimerAt(a, at)
	defer ordinary.Stop()

	d.sleep(time.Hour)
	a.Wake()
	d.Advance(0)
	select {
	case <-timer.C:
	default:
		t.Error("the timer did not fire")
	}
	if !called || !errors.Is(ctx.Err(), context.DeadlineExceeded) || !errors.Is(context.Cause(ctx), cause) {
		t.Errorf("called %v, context %v (%v)", called, ctx.Err(), context.Cause(ctx))
	}
	select {
	case <-ordinary.C:
		t.Error("a timer outside the view counted sleep")
	default:
	}
}

// The view tells the time its alarms wait for, not that of the base.
func TestWallViewOfOwnTime(t *testing.T) {
	d := newDevice()
	wall := timeshim.Wall(timeshim.NewAlarms(d, func() time.Time { return d.Now().Add(time.Hour) }))
	timer := timeshim.NewTimer(wall, time.Minute)
	if got := wall.Now().Sub(d.Now().Round(0)); got != time.Hour {
		t.Fatalf("the view is %v ahead", got)
	}
	d.Advance(time.Minute)
	select {
	case <-timer.C:
	default:
		t.Fatal("the timer did not fire")
	}
	checkPending(t, d.Fake, 0)
}

// A clock around Alarms keeps the time its alarms wait for, ahead or behind.
func TestWallViewOfWrappedAlarms(t *testing.T) {
	for _, ahead := range []time.Duration{-time.Hour, time.Hour} {
		d := newDevice()
		c := struct{ *timeshim.Alarms }{timeshim.NewAlarms(d, func() time.Time { return d.Now().Add(ahead) })}
		wall := timeshim.Wall(c)
		at := c.WallNow().Add(time.Minute)
		ctx, cancel := timeshim.WithDeadline(t.Context(), wall, at)
		timer := timeshim.NewTimerAt(wall, at)
		d.Advance(time.Minute - 1)
		if ctx.Err() != nil || len(timer.C) != 0 {
			t.Fatal("due early")
		}
		d.Advance(1)
		if ctx.Err() == nil || len(timer.C) != 1 {
			t.Fatal("not due at its wall time")
		}
		cancel()
		checkPending(t, d.Fake, 0)
	}
}

func TestWallOfOtherClocks(t *testing.T) {
	f := timeshim.NewFake(alarmStart)
	if timeshim.Wall(f) != timeshim.Clock(f) {
		t.Fatal("Wall changed a clock without alarms")
	}
	timeshim.Wake(f)
	if _, ok := timeshim.Wall(timeshim.Real).(timeshim.AlarmClock); !ok {
		t.Fatal("a view of Real has no alarms")
	}
}

// One Alarms may serve a bubble and the time before and after it.
func TestAlarmsInBubble(t *testing.T) {
	var a timeshim.Alarms
	outside := func() { a.AtFunc(time.Now().Add(time.Hour), func() {}).Stop() }
	outside()
	synctest.Test(t, func(t *testing.T) {
		for _, c := range []timeshim.Clock{&a, timeshim.Real} {
			began := time.Now()
			timer := timeshim.NewTimerAt(timeshim.Wall(c), began.Add(5*time.Hour))
			<-timer.C
			if d := time.Since(began); d != 5*time.Hour {
				t.Fatalf("fired after %v", d)
			}
		}
	})
	outside()
}

func TestTimeline(t *testing.T) {
	d := newDevice()
	l := timeshim.NewTimeline(timeshim.NewAlarms(d, nil))
	check := func(want time.Duration) {
		t.Helper()
		d.Advance(time.Second)
		if got := l.At(d.Now()).Sub(l.Origin()); got != want {
			t.Fatalf("timeline at %v, want %v", got, want)
		}
	}
	check(time.Second)
	d.slept += 8 * time.Hour // as the monotonic clock, Now does not count it
	check(8*time.Hour + 2*time.Second)
	check(8*time.Hour + 3*time.Second)
	if got := l.Now().Sub(l.Origin()); got != 8*time.Hour+3*time.Second {
		t.Fatalf("now %v", got)
	}
	d.slept += time.Hour
	d.Advance(time.Millisecond)
	if got := l.Now().Sub(l.Origin()); got != 8*time.Hour+3*time.Second+time.Millisecond {
		t.Fatalf("sleep was looked for more than once a second: %v", got)
	}
}

// A timeline sees through a view to the time that nobody sets.
func TestTimelineOfWallView(t *testing.T) {
	d := newDevice()
	var set time.Duration
	wall := timeshim.Wall(timeshim.NewAlarms(d, func() time.Time { return d.Now().Add(set) }))
	l := timeshim.NewTimeline(wall)
	set = time.Hour
	d.Advance(time.Second)
	if now, at := l.Now(), l.At(wall.Now()); now.Sub(l.Origin()) != time.Second || !at.Equal(now) {
		t.Fatalf("setting the wall clock moved the timeline to %v, %v", now, at)
	}
}

func TestTimelineCheck(t *testing.T) {
	d := newDevice()
	l := timeshim.NewTimeline(d)
	d.Advance(time.Second)
	l.Now()
	d.slept += 8 * time.Hour
	d.Advance(time.Millisecond)
	if got := l.Check().Sub(l.Origin()); got != 8*time.Hour+time.Second+time.Millisecond {
		t.Fatalf("right after sleep: %v", got)
	}
}

// A Wake at either end of a stack of clocks reaches the alarms of all, and
// clocks without alarms are not kept.
func TestWakeReachesAll(t *testing.T) {
	d := newDevice()
	low := timeshim.NewAlarms(d, nil)
	middle := timeshim.NewAlarms(low, nil)
	high := timeshim.NewAlarms(middle, nil)
	for _, c := range []*timeshim.Alarms{low, middle, high} {
		fired := 0
		at := d.Now().Add(time.Hour)
		low.AtFunc(at, func() { fired++ })
		high.AtFunc(at, func() { fired++ })
		d.sleep(time.Hour)
		c.Wake()
		d.Advance(0)
		if fired != 2 {
			t.Fatalf("%d of 2 alarms after Wake", fired)
		}
		checkPending(t, d.Fake, 0)
	}
	calls := 0
	timeshim.OnWake(d, func() { t.Error("a plain clock called") })()
	stop := timeshim.OnWake(timeshim.Wall(high), func() { calls++ })
	low.Wake()
	high.Wake()
	stop()
	low.Wake()
	if calls != 2 {
		t.Fatalf("OnWake called %d times, want 2", calls)
	}
}

// Wakes from below run against changes from above without a deadlock.
func TestWakeRace(t *testing.T) {
	d := newDevice()
	low := timeshim.NewAlarms(d, nil)
	high := timeshim.NewAlarms(low, nil)
	at := d.Now().Add(time.Hour)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 2000 {
			low.Wake()
			high.Wake()
		}
	}()
	for range 2000 {
		if !high.AtFunc(at, func() {}).Stop() {
			t.Error("not pending before its time")
		}
	}
	<-done
	checkPending(t, d.Fake, 0)
}

// Steps in both directions are noticed in the time that CheckEvery sets.
func TestCheckEvery(t *testing.T) {
	d := newDevice()
	a := timeshim.NewAlarms(d, nil).CheckEvery(time.Second)
	fired := false
	a.AtFunc(d.Now().Add(time.Hour), func() { fired = true })
	d.moved -= 24 * time.Hour
	d.Advance(10 * time.Second)
	if fired {
		t.Fatal("fired early")
	}
	d.moved += 25 * time.Hour
	d.Advance(time.Second)
	if !fired {
		t.Fatal("step not noticed within a second")
	}
	checkPending(t, d.Fake, 0)
}
