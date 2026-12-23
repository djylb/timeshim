package wallclock

import (
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestAlarmFollowsCorrection(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	c := New(m, 0)
	fired := 0
	set := func() { c.AtFunc(start.Add(time.Hour), func() { fired++ }) }
	set()
	c.Observe(start.Add(2 * time.Hour).Unix())
	m.run(0)
	if fired != 1 || m.Pending() != 0 {
		t.Fatalf("fired %d times, %d timers left after Observe", fired, m.Pending())
	}

	c = New(m, 0)
	set()
	c.Raise(start.Add(time.Hour).Unix())
	m.run(0)
	if fired != 2 {
		t.Fatal("not fired after Raise")
	}

	// A correction to an earlier time postpones the alarm.
	c = New(m, 0)
	set()
	c.Observe(start.Add(-time.Hour).Unix())
	m.run(2*time.Hour - time.Second)
	if fired != 2 {
		t.Fatal("fired early")
	}
	m.run(time.Second)
	if fired != 3 {
		t.Fatal("not fired at the corrected time")
	}
}

// Setting the wall clock back prolongs no deadline once the clock is measured,
// and sleep counts.
func TestAlarmIgnoresWallClock(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	c := New(m, 0)
	c.Observe(start.Unix())
	fired := false
	c.AtFunc(start.Add(10*time.Hour), func() { fired = true })
	back := timeshim.NewFake(start.Add(-24 * time.Hour))
	c.base = &machine{Fake: back, elapsed: 9 * time.Hour}
	c.Wake()
	m.Advance(time.Hour)
	if fired {
		t.Fatal("fired early")
	}
	c.base = &machine{Fake: back, elapsed: 10 * time.Hour}
	c.Wake()
	m.Advance(0)
	if !fired {
		t.Fatal("setting the wall clock back prolonged the deadline")
	}
}

// Alarms over a Clock, whose Now has no monotonic reading, notice sleep too.
func TestAlarmsOverClock(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	c := New(m, 0)
	c.Observe(start.Unix())
	fired := false
	timeshim.NewAlarms(c, nil).AtFunc(start.Add(9*time.Hour), func() { fired = true })
	m.elapsed += 9 * time.Hour
	m.run(time.Minute)
	if !fired {
		t.Fatal("not fired within a minute after sleep")
	}
}

func TestTimelineIgnoresCorrection(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	c := New(m, 0)
	alarms := timeshim.NewAlarms(c, nil)
	for _, clock := range []timeshim.Clock{c, alarms, timeshim.Wall(c), timeshim.Wall(alarms)} {
		l := timeshim.NewTimeline(clock)
		c.Observe(c.Now().Add(time.Hour).Unix())
		m.run(time.Second)
		if got := l.At(clock.Now()).Sub(l.Origin()); got != time.Second {
			t.Fatalf("%T: a correction moved the timeline by %v", clock, got-time.Second)
		}
	}
}

// A correction reaches alarms on top of the clock, and so does a Wake of the
// clock below it.
func TestAlarmsAboveFollow(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	low := timeshim.NewAlarms(m, nil)
	c := New(low, 0)
	above := timeshim.NewAlarms(c, nil)
	fired := 0
	above.AtFunc(start.Add(time.Hour), func() { fired++ })
	c.Observe(start.Add(2 * time.Hour).Unix())
	m.run(0)
	if fired != 1 {
		t.Fatal("not fired after the correction")
	}
	above.AtFunc(start.Add(10*time.Hour), func() { fired++ })
	m.elapsed += 8 * time.Hour
	low.Wake()
	m.run(0)
	if fired != 2 || m.Pending() != 0 {
		t.Fatalf("fired %d times, %d timers left", fired, m.Pending())
	}
}
