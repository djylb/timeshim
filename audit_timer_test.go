package timeshim

import (
	"testing"
	"time"
)

// auditForwardClock intentionally hides *Fake so the generic Clock path is used.
type auditForwardClock struct{ base *Fake }

func (c auditForwardClock) Now() time.Time { return c.base.Now() }
func (c auditForwardClock) AfterFunc(d time.Duration, f func()) Timer {
	return c.base.AfterFunc(d, f)
}

func TestAuditWrappedTimerAtRenewsSaturatedDelay(t *testing.T) {
	for _, reset := range []bool{false, true} {
		name := "new"
		if reset {
			name = "reset"
		}
		t.Run(name, func(t *testing.T) {
			base := NewFake(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
			clock := auditForwardClock{base}
			at := base.Now().AddDate(500, 0, 0)
			var timer *ChanTimer
			if reset {
				timer = NewTimer(clock, time.Hour)
				timer.ResetAt(at)
			} else {
				timer = NewTimerAt(clock, at)
			}
			defer timer.Stop()
			first, ok := base.AdvanceToNext()
			if !ok || !first.Before(at) {
				t.Fatal("expected an intermediate saturated delay", first, ok)
			}
			select {
			case got := <-timer.C:
				t.Fatal("timer fired before its absolute target", got)
			default:
			}
			if _, ok := base.Next(); !ok {
				t.Fatal("future timer lost its registration after an intermediate callback")
			}
			base.AdvanceTo(at)
			select {
			case got := <-timer.C:
				if !got.Equal(at) {
					t.Fatalf("got %s, want %s", got, at)
				}
			default:
				t.Fatal("timer did not fire at its target")
			}
		})
	}
}

// All advances are explicit. The input exercises only bounded, valid timer use.
func FuzzAuditTimerAt(f *testing.F) {
	f.Add(uint16(10), uint16(3), uint16(9), true)
	f.Add(uint16(1), uint16(40), uint16(0), false)
	f.Add(uint16(0), uint16(3), uint16(9), false)
	f.Fuzz(func(t *testing.T, deadline, first, replacement uint16, reset bool) {
		base := NewFake(time.Unix(1, 0))
		clock := auditForwardClock{base}
		at := base.Now().Add(time.Duration(deadline%100+1) * time.Millisecond)
		if deadline%16 == 0 {
			at = base.Now().AddDate(500, 0, 0)
		}
		timer := NewTimerAt(clock, at)
		defer timer.Stop()
		base.Advance(time.Duration(first%100) * time.Millisecond)
		if reset {
			at = base.Now().Add(time.Duration(replacement%100+1) * time.Millisecond)
			timer.ResetAt(at)
		}
		base.AdvanceTo(at)
		select {
		case got := <-timer.C:
			if !got.Equal(at) {
				t.Fatalf("got %s, want %s", got, at)
			}
		default:
			t.Fatal("due timer was not delivered")
		}
	})
}

func BenchmarkAuditWrappedTimerAt(b *testing.B) {
	base := NewFake(time.Unix(1, 0))
	clock := auditForwardClock{base}
	b.ReportAllocs()
	for b.Loop() {
		timer := NewTimerAt(clock, base.Now().Add(time.Second))
		base.Advance(time.Second)
		<-timer.C
		timer.Stop()
	}
}

type auditShiftClock struct {
	base  *Fake
	shift time.Duration
}

func (c *auditShiftClock) Now() time.Time { return c.base.Now().Add(c.shift) }
func (c *auditShiftClock) AfterFunc(d time.Duration, f func()) Timer {
	return c.base.AfterFunc(d, f)
}

func TestAuditWrappedTimerSurvivesBackwardCorrection(t *testing.T) {
	for _, ticking := range []bool{false, true} {
		name := "timer"
		if ticking {
			name = "ticker"
		}
		t.Run(name, func(t *testing.T) {
			base := NewFake(time.Unix(100000, 0))
			clock := &auditShiftClock{base: base}
			at := clock.Now().Add(time.Minute)
			var ch <-chan time.Time
			if ticking {
				ticker := NewTicker(clock, time.Minute)
				defer ticker.Stop()
				ch = ticker.C
			} else {
				timer := NewTimerAt(clock, at)
				defer timer.Stop()
				ch = timer.C
			}
			clock.shift = -time.Hour
			base.Advance(time.Minute)
			if base.Pending() == 0 {
				t.Fatal("backward correction permanently disarmed the future timer")
			}
			base.Advance(time.Hour)
			select {
			case got := <-ch:
				if !got.Equal(at) {
					t.Fatalf("got %s, want %s", got, at)
				}
			default:
				t.Fatal("corrected clock reached the target without a delivery")
			}
		})
	}
}
