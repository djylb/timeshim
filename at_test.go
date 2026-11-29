package timeshim

import (
	"testing"
	"time"
)

// stale reads the clock in another goroutine, lets an advance to the
// deadline finish, and only then arms: the race of a
// caller that converts a deadline to a delay while another goroutine advances.
func stale(c *Fake, deadline time.Time, arm func()) {
	read := make(chan time.Time)
	advanced := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		read <- c.Now()
		<-advanced
		arm()
	}()
	<-read
	c.AdvanceTo(deadline)
	close(advanced)
	<-done
}

func TestAfterFuncAtStaleRead(t *testing.T) {
	c := NewFake(epoch)
	deadline := epoch.Add(time.Second)
	fired := 0
	stale(c, deadline, func() {
		AfterFuncAt(c, deadline, func() { fired++ })
	})
	c.AdvanceTo(deadline)
	if fired != 1 {
		t.Fatalf("fired %d times at the deadline, want 1", fired)
	}
}

func TestNewTimerAtStaleRead(t *testing.T) {
	c := NewFake(epoch)
	deadline := epoch.Add(time.Second)
	var tm *ChanTimer
	stale(c, deadline, func() { tm = NewTimerAt(c, deadline) })
	c.AdvanceTo(deadline)
	select {
	case v := <-tm.C:
		if !v.Equal(deadline) {
			t.Fatalf("got %v, want %v", v, deadline)
		}
	default:
		t.Fatal("timer not fired at the deadline")
	}
}

func TestAfterFuncAt(t *testing.T) {
	c := NewFake(epoch)
	var got []time.Time
	rec := func() { got = append(got, c.Now()) }
	tm := AfterFuncAt(c, epoch.Add(2*time.Second), rec)
	past := AfterFuncAt(c, epoch.Add(-time.Second), rec)
	if d := c.Deadlines(); len(d) != 2 || !d[0].Equal(epoch) {
		t.Fatalf("deadlines %v: a past target is due at once", d)
	}
	c.Advance(0)
	if len(got) != 1 || !got[0].Equal(epoch) {
		t.Fatalf("past target: got %v", got)
	}
	if past.Stop() {
		t.Error("Stop of a fired timer reported pending")
	}
	if !ResetAt(c, tm, epoch.Add(5*time.Second)) {
		t.Error("ResetAt of a pending timer reported not pending")
	}
	c.Advance(4 * time.Second)
	if len(got) != 1 {
		t.Fatal("fired before the reset target")
	}
	c.Advance(time.Second)
	if len(got) != 2 || !got[1].Equal(epoch.Add(5*time.Second)) {
		t.Fatalf("got %v", got)
	}
	if ResetAt(c, tm, epoch) {
		t.Error("ResetAt of a fired timer reported pending")
	}
	c.Advance(0)
	if len(got) != 3 {
		t.Fatal("ResetAt to a past target not due at once")
	}
	ResetAt(c, tm, c.Now().Add(time.Second))
	if !tm.Stop() || tm.Stop() {
		t.Error("Stop reports")
	}
	c.Advance(time.Hour)
	if len(got) != 3 || c.Pending() != 0 {
		t.Fatal("stopped timer fired or stayed registered")
	}
}

func TestNewTimerAt(t *testing.T) {
	c := NewFake(epoch)
	past := NewTimerAt(c, epoch.Add(-time.Second))
	select {
	case v := <-past.C:
		if !v.Equal(epoch) {
			t.Fatalf("past target delivered %v", v)
		}
	default:
		t.Fatal("past target not ready at once")
	}
	if c.Pending() != 0 {
		t.Fatal("past target left a registration")
	}
	tm := NewTimerAt(c, epoch.Add(time.Second))
	if !tm.ResetAt(epoch.Add(3 * time.Second)) {
		t.Error("ResetAt of a pending timer reported not pending")
	}
	c.Advance(2 * time.Second)
	select {
	case <-tm.C:
		t.Fatal("fired before the reset target")
	default:
	}
	c.Advance(time.Second)
	if v := <-tm.C; !v.Equal(epoch.Add(3 * time.Second)) {
		t.Fatalf("got %v", v)
	}
	c.Advance(time.Second) // now epoch+4s
	tm.ResetAt(c.Now().Add(time.Second))
	c.Advance(time.Second)
	// Fired but not received: ResetAt drops the stale value.
	if !tm.ResetAt(c.Now().Add(time.Second)) {
		t.Error("ResetAt of a fired, unreceived timer reported not pending")
	}
	select {
	case <-tm.C:
		t.Fatal("stale value after ResetAt")
	default:
	}
	if tm.ResetAt(c.Now()) != true {
		t.Error("ResetAt of a pending timer to a past target reported not pending")
	}
	if v := <-tm.C; !v.Equal(c.Now()) || c.Pending() != 0 {
		t.Fatalf("past ResetAt delivered %v, %d pending", v, c.Pending())
	}
	tm.ResetAt(c.Now().Add(time.Second))
	if !tm.Stop() || tm.Stop() {
		t.Error("Stop reports")
	}
	c.Advance(time.Hour)
	select {
	case <-tm.C:
		t.Fatal("stopped timer fired")
	default:
	}
	if c.Pending() != 0 {
		t.Fatalf("%d pending", c.Pending())
	}
}

// wrapped hides *Fake from the type switches, as any other Clock would.
type wrapped struct{ *Fake }

func TestAtOnWrappedClock(t *testing.T) {
	f := NewFake(epoch)
	c := wrapped{f}
	fired := false
	AfterFuncAt(c, epoch.Add(time.Second), func() { fired = true })
	tm := NewTimerAt(c, epoch.Add(2*time.Second))
	past := NewTimerAt(c, epoch)
	if v := <-past.C; !v.Equal(epoch) {
		t.Fatalf("past target delivered %v", v)
	}
	f.Advance(time.Second)
	if !fired {
		t.Fatal("AfterFuncAt not fired")
	}
	f.Advance(time.Second)
	if v := <-tm.C; !v.Equal(epoch.Add(2 * time.Second)) {
		t.Fatalf("got %v", v)
	}
	tm.ResetAt(f.Now().Add(time.Second))
	if !tm.Stop() {
		t.Error("Stop of a pending timer reported not pending")
	}
}

func TestAtOnReal(*testing.T) {
	tm := NewTimerAt(Real, time.Now().Add(-time.Second))
	<-tm.C
	done := make(chan struct{})
	at := AfterFuncAt(Real, time.Now().Add(time.Hour), func() { close(done) })
	ResetAt(Real, at, time.Now())
	<-done
}

// offset runs its own timeline ahead of the Fake it wraps but hands out the
// Fake's timers.
type offset struct{ *Fake }

func (o offset) Now() time.Time { return o.Fake.Now().Add(time.Hour) }

func TestResetAtOtherTimeline(t *testing.T) {
	f := NewFake(epoch)
	c := offset{f}
	fired := false
	tm := c.AfterFunc(time.Minute, func() { fired = true })
	ResetAt(c, tm, c.Now().Add(time.Second))
	f.Advance(time.Second)
	if !fired {
		t.Fatal("ResetAt took a target on another timeline as the Fake's")
	}
}
