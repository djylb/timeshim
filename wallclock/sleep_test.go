package wallclock

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

var start = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

// machine is a base clock whose wall time and elapsed time move apart. Its
// timers and readings of Now stand still while it sleeps.
type machine struct {
	*timeshim.Fake
	elapsed time.Duration
	broken  bool // no reading of elapsed time
}

func (m *machine) Elapsed() (time.Duration, bool) { return m.elapsed, !m.broken }

// run advances in steps no longer than an alarm's check, so that timers firing
// within Advance find the two times close together.
func (m *machine) run(d time.Duration) {
	for {
		step := min(d, time.Minute)
		m.elapsed += step
		m.Advance(step)
		if d -= step; d == 0 {
			return
		}
	}
}

func checkNow(t *testing.T, c *Clock, want time.Time) {
	t.Helper()
	if got := c.Now(); !got.Equal(want) {
		t.Fatalf("now %v, want %v", got, want)
	}
}

func TestSleepCounts(t *testing.T) {
	const slept = 8 * time.Hour
	m := &machine{Fake: timeshim.NewFake(start.AddDate(0, 0, -1))}
	observed, raised, initial := New(m, 0), New(m, 0), New(m, start.Unix())
	observed.Observe(start.Unix())
	raised.Raise(start.Unix())
	m.run(time.Minute)
	m.elapsed += slept
	m.run(time.Minute)

	want := start.Add(slept + 2*time.Minute)
	for _, c := range []*Clock{observed, raised, initial} {
		checkNow(t, c, want)
	}
	if got := observed.State(); got.Time != want.Unix() || got.Offset != 24*time.Hour+slept {
		t.Fatalf("state after sleep %+v", got)
	}
	if got := raised.State().Floor; got != want.Unix() {
		t.Fatalf("saved bound %d, want %d", got, want.Unix())
	}
	raised.Raise(want.Add(-time.Minute).Unix())
	checkNow(t, raised, want)
	if got, ok := observed.Elapsed(); !ok || got != m.elapsed {
		t.Fatalf("elapsed (%v, %v), want %v", got, ok, m.elapsed)
	}
}

func TestMovedWallClock(t *testing.T) {
	for _, step := range []time.Duration{-30 * 24 * time.Hour, 30 * 24 * time.Hour} {
		m := &machine{Fake: timeshim.NewFake(start)}
		c := New(m, 0)
		c.Observe(start.Unix())
		m.Fake = timeshim.NewFake(start.Add(step))
		m.run(time.Hour)
		checkNow(t, c, start.Add(time.Hour))
	}
}

// Losing the reading falls back to the base clock's Now for the whole
// interval rather than mixing two time lines.
func TestElapsedUnavailable(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start), elapsed: time.Hour}
	c := New(m, 0)
	c.Observe(start.Add(time.Hour).Unix())
	m.broken = true
	m.run(time.Minute)
	checkNow(t, c, start.Add(time.Hour+time.Minute))
}

// at is a reading without a clock that counts sleep: the wall clock has
// moved by wall and the monotonic clock by awake.
func at(origin time.Time, wall, awake time.Duration) reading {
	return reading{local: start.Add(awake), wall: origin.Add(wall)}
}

func TestSleepWithoutElapsed(t *testing.T) {
	const (
		hour = time.Hour
		year = 365 * 24 * hour
	)
	for _, tc := range []struct {
		name        string
		skew        time.Duration // of the wall clock at the observation
		wall, awake time.Duration
		want        time.Duration
	}{
		{"awake", 0, hour, hour, hour},
		{"slept", 0, 9 * hour, hour, 9 * hour},
		{"slept, wall clock ahead", 3 * hour, 9 * hour, hour, 9 * hour},
		{"slept, wall clock behind", -20 * hour, 9 * hour, hour, 9 * hour},
		{"slept longer than the wall clock is behind", -2 * hour, 9 * hour, hour, 7 * hour},
		{"set back", 0, -3 * hour, hour, hour},
		{"set ahead", 0, year, hour, year},
		{"corrected from behind", -56 * year, 56*year + hour, hour, hour},
		{"corrected to slightly less", -56 * year, 56*year + hour - time.Minute, hour, hour},
		{"corrected to slightly more", -56 * year, 56*year + hour + time.Minute, hour, hour + time.Minute},
		{"corrected from ahead", 3 * hour, -2 * hour, hour, hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := start.Add(tc.skew)
			s := sample{taken: at(origin, 0, 0), reference: start}
			now := at(origin, tc.wall, tc.awake)
			if got := s.estimate(now).Sub(start); got != tc.want {
				t.Errorf("estimate moved by %v, want %v", got, tc.want)
			}
			if got := s.bound(now).Sub(start); got != tc.awake {
				t.Errorf("bound moved by %v, want %v", got, tc.awake)
			}
		})
	}
}

func TestVirtualTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New(nil, 0)
		began := time.Now()
		c.Observe(start.Unix())
		time.Sleep(8 * time.Hour)
		checkNow(t, c, start.Add(8*time.Hour))
		if d := time.Since(began); d != 8*time.Hour {
			t.Fatalf("bubble moved by %v", d)
		}
	})
}

// Reset takes nothing over from the former source, and no alarm sees the local
// time between the two.
func TestReset(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start.AddDate(1, 0, 0))} // a year ahead
	c := New(m, start.AddDate(0, 0, -30).Unix())
	c.Raise(start.AddDate(10, 0, 0).Unix())
	c.Observe(start.AddDate(10, 0, 0).Unix())
	c.Reset(start.AddDate(0, 0, -1).Unix(), start.Unix())
	if got := c.Now(); !got.Equal(start) {
		t.Fatalf("now %v, want %v", got, start)
	}
	if s := c.State(); !s.Measured || s.Floor != start.AddDate(0, 0, -1).Unix() {
		t.Fatalf("state %+v", s)
	}

	fired, updates, changed := false, 0, c.Changes()
	c.AtFunc(start.Add(time.Hour), func() { fired = true })
	c.OnUpdate(func() { updates++ })
	c.Reset(0, start.Add(time.Minute).Unix())
	m.run(0)
	select {
	case <-changed:
	default:
		t.Fatal("no change")
	}
	if fired || updates != 1 || c.State().Floor != 0 {
		t.Fatalf("fired %v, %d updates, state %+v", fired, updates, c.State())
	}
	m.run(59 * time.Minute)
	if !fired {
		t.Fatal("the alarm does not follow the new source")
	}

	c.Restore(State{Offset: time.Hour, Measured: true, Time: start.Unix()})
	c.Reset(0, 0)
	if c.Measured() || !c.Now().Equal(m.Now().Round(0)) {
		t.Fatalf("now %v, measured %v", c.Now(), c.Measured())
	}
}

func TestBound(t *testing.T) {
	m := &machine{Fake: timeshim.NewFake(start)}
	if got := New(m, 0).Bound(); !got.IsZero() {
		t.Fatalf("bound %v without one", got)
	}
	c := New(m, start.AddDate(0, 0, -30).Unix())
	m.run(time.Hour)
	c.Observe(start.AddDate(1, 0, 0).Unix())
	if got, want := c.Bound(), start.AddDate(0, 0, -30).Add(time.Hour); !got.Equal(want) {
		t.Fatalf("initial bound %v, want %v", got, want)
	}
	c.Raise(start.Unix())
	m.run(time.Hour)
	if got, want := c.Bound(), start.Add(time.Hour); !got.Equal(want) {
		t.Fatalf("raised bound %v, want %v", got, want)
	}
}
