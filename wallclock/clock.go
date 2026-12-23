// Package wallclock estimates wall time from trusted observations. It uses
// an injected clock to advance observations and lower bounds by the time that
// has passed, including time the machine slept. The caller authenticates
// observations and manages persistence.
//
// A base that is a [timeshim.ElapsedClock] and has a reading tells the time
// that passed, whatever happens to the wall clock. [timeshim.Real] does so on
// Linux, Android, macOS, iOS, OpenBSD and Windows. Without such a reading, a wall clock
// that ran ahead of the monotonic one either counted a sleep or was set, and
// the package has to choose:
//
//   - Lower bounds advance by the monotonic clock alone, so they stay true but
//     fall behind by the time slept.
//   - Observations count the difference as sleep, since an estimate that is
//     late by hours can make a caller refuse the very source that would correct
//     it. The cost is that setting the wall clock forward moves the estimate as
//     far ahead, until it is set back or newer observations outweigh it.
//   - The exception is a wall clock that was behind and now reads a time
//     between the two answers. It was probably corrected, so it is taken as it
//     is. If it was a sleep after all, the estimate is late by the error the
//     wall clock had.
package wallclock

import (
	"math"
	"slices"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

const (
	// Take the median over a bounded window to limit the influence of outliers.
	sampleWindow = 5
	// Whole-second observations do not warrant a small correction.
	deadband = 2 * time.Second
	// A wall clock this close to an estimate agrees with it: two sources of
	// correct time can differ by minutes.
	agreement = 5 * time.Minute
)

// Clock is a [timeshim.Clock] that estimates wall time. Its zero value uses
// [timeshim.Real] with no lower bound or observations. It is safe for concurrent
// use and must not be copied after first use. An injected clock must support
// concurrent use. Clock reads the base time under its lock, so the base's Now
// and Elapsed must run independently of Clock. Clock starts no goroutines and
// owns a timer only while alarms of AtFunc are pending.
type Clock struct {
	base timeshim.Clock
	mu   sync.Mutex

	observations   []sample // oldest first
	restoredOffset time.Duration
	restored       bool
	onUpdate       func()
	changes        chan struct{}
	alarms         *timeshim.Alarms // nil until the first AtFunc
	initialFloor   sample
	floor          sample
}

// reading is one look at the base clock.
type reading struct {
	local   time.Time // may carry a monotonic reading
	wall    time.Time // without one
	elapsed time.Duration
	counted bool // elapsed is valid and includes sleep
}

type sample struct {
	taken     reading
	reference time.Time
}

// bound returns the reference advanced by the time that has certainly passed.
func (s sample) bound(now reading) time.Time {
	if s.taken.counted && now.counted {
		return s.reference.Add(now.elapsed - s.taken.elapsed)
	}
	return s.reference.Add(now.local.Sub(s.taken.local))
}

// estimate returns the reference advanced by the time that has probably
// passed. See the package comment for the choice made without a clock that
// counts sleep.
func (s sample) estimate(now reading) time.Time {
	awake := s.bound(now)
	if s.taken.counted && now.counted {
		return awake
	}
	slept := s.reference.Add(now.wall.Sub(s.taken.wall))
	switch {
	case !slept.After(awake):
		return awake
	case now.wall.Before(awake.Add(-agreement)) || !now.wall.Before(slept):
		return slept
	case now.wall.Before(awake):
		return awake
	default:
		return now.wall
	}
}

// New returns a clock over base. A nil base uses [timeshim.Real]. The initial
// lower bound is given in Unix seconds and advances with time. It applies
// until an observation or a restored offset provides a measurement. A
// nonpositive or unrepresentable bound is ignored.
func New(base timeshim.Clock, initialFloorUnix int64) *Clock {
	c := &Clock{base: base}
	if floor := unixTime(initialFloorUnix); !floor.IsZero() {
		c.initialFloor = sample{taken: c.read(), reference: floor}
	}
	return c
}

// Observe records a trusted source's wall time in Unix seconds at the current
// base time. It ignores nonpositive or unrepresentable times. The estimate
// uses the median of the latest five observations (the upper median if the
// window has an even number of observations). An absolute skew below two
// seconds uses the local wall time.
func (c *Clock) Observe(unix int64) {
	at := unixTime(unix)
	if at.IsZero() {
		return
	}

	f := c.observe(at)
	c.wakeAlarms()
	if f != nil {
		f()
	}
}

func (c *Clock) observe(at time.Time) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	before, measured := c.estimateLocked(now)
	if len(c.observations) == sampleWindow {
		copy(c.observations, c.observations[1:])
		c.observations = c.observations[:sampleWindow-1]
	}
	c.observations = append(c.observations, sample{taken: now, reference: at})
	after, _ := c.estimateLocked(now)
	if !measured || !after.Equal(before) {
		c.signalLocked()
	}
	return c.onUpdate
}

// OnUpdate replaces the function called after each accepted observation, each
// raise of the trusted lower bound and each Reset. Pass nil to clear it.
// Observe, Raise and Reset call the selected function synchronously and outside
// the clock's lock, so it may call Clock methods. Restore does not call it.
// Concurrent updates may call it concurrently. Replacement does not wait for
// in-flight calls. If the callback persists state, serialize the snapshot and
// write as a unit.
func (c *Clock) OnUpdate(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onUpdate = f
}

// Raise lifts the trusted lower bound to a time known to have passed, in Unix
// seconds. The bound advances with time and remains in effect after
// measurements. Only Reset lowers it, so pass only times that a trusted issuer
// vouches for, not a source's current time. A nonpositive, unrepresentable, or
// earlier time is ignored.
func (c *Clock) Raise(unix int64) {
	at := unixTime(unix)
	if at.IsZero() {
		return
	}

	f := c.raise(at)
	c.wakeAlarms()
	if f != nil {
		f()
	}
}

func (c *Clock) raise(at time.Time) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.raiseLocked(c.read(), at) {
		return nil
	}
	c.signalLocked()
	return c.onUpdate
}

func (c *Clock) raiseLocked(now reading, at time.Time) bool {
	if !c.floor.reference.IsZero() && !at.After(c.floor.bound(now)) {
		return false
	}
	c.floor = sample{taken: now, reference: at}
	return true
}

// Reset forgets every observation, the restored offset and the trusted lower
// bound, then raises the bound to floorUnix and observes observedUnix, as
// Raise and Observe do. Use it when the clock passes to another trusted
// issuer, whose times say nothing about the former one's. It is one step: no
// reading and no alarm sees the clock in between. A nonpositive or
// unrepresentable time is left out. The initial lower bound stays, and applies
// again until there is a measurement.
func (c *Clock) Reset(floorUnix, observedUnix int64) {
	f := c.reset(unixTime(floorUnix), unixTime(observedUnix))
	c.wakeAlarms()
	if f != nil {
		f()
	}
}

func (c *Clock) reset(floor, observed time.Time) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	c.observations, c.restoredOffset, c.restored, c.floor = nil, 0, false, sample{}
	if !floor.IsZero() {
		c.raiseLocked(now, floor)
	}
	if !observed.IsZero() {
		c.observations = append(c.observations, sample{taken: now, reference: observed})
	}
	c.signalLocked()
	return c.onUpdate
}

// Bound returns the time that has certainly been reached: the later of the
// initial and the trusted lower bound, both advanced to now. It uses neither
// the local wall time nor observations, and is the zero time if there is no
// bound.
func (c *Clock) Bound() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	var at time.Time
	for _, floor := range []sample{c.initialFloor, c.floor} {
		if !floor.reference.IsZero() {
			if b := floor.bound(now); b.After(at) {
				at = b
			}
		}
	}
	return at
}

// Measured reports whether a live observation or restored offset is available.
func (c *Clock) Measured() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.observations) > 0 || c.restored
}

// Skew returns the measured wall time minus the local wall time before applying
// any lower bound. The duration saturates at the limits of [time.Duration]. The
// boolean reports whether a measurement is available.
func (c *Clock) Skew() (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	estimate, measured := c.estimateLocked(now)
	return estimate.Sub(now.wall), measured
}

// estimateLocked returns a wall-only time before applying either bound.
// Comparing the projected times directly preserves the median even when the
// skew exceeds a Duration.
func (c *Clock) estimateLocked(now reading) (time.Time, bool) {
	local := now.wall
	if len(c.observations) == 0 {
		return local.Add(c.restoredOffset), c.restored
	}
	var scratch [sampleWindow]time.Time
	estimates := scratch[:len(c.observations)]
	for i, obs := range c.observations {
		estimates[i] = obs.estimate(now)
	}
	slices.SortFunc(estimates, time.Time.Compare)
	estimate := estimates[len(estimates)/2]
	if skew := estimate.Sub(local); skew > -deadband && skew < deadband {
		return local, true
	}
	return estimate, true
}

// Now returns the estimated wall time, subject to the lower bounds, in the
// base clock's location. It omits the monotonic reading and can move backward
// as observations correct the estimate. Use Elapsed, or Local if sleep does not
// matter, to measure elapsed time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	estimate, measured := c.estimateLocked(now)
	return c.applyFloorLocked(now, estimate, measured).In(now.local.Location())
}

func (c *Clock) applyFloorLocked(now reading, estimate time.Time, measured bool) time.Time {
	if !measured && !c.initialFloor.reference.IsZero() {
		if floor := c.initialFloor.bound(now); floor.After(estimate) {
			estimate = floor
		}
	}
	if !c.floor.reference.IsZero() {
		if floor := c.floor.bound(now); floor.After(estimate) {
			estimate = floor
		}
	}
	return estimate
}

// Local returns the uncorrected base reading, including any monotonic reading
// supplied by the base clock.
func (c *Clock) Local() time.Time { return timeshim.Or(c.base).Now() }

// Elapsed returns the base clock's time including sleep, and false if the base
// is not a [timeshim.ElapsedClock] or has no such reading. Corrections do not
// affect it.
func (c *Clock) Elapsed() (time.Duration, bool) {
	if base, ok := timeshim.Or(c.base).(timeshim.ElapsedClock); ok {
		return base.Elapsed()
	}
	return 0, false
}

func (c *Clock) read() reading {
	r := reading{local: c.Local()}
	r.wall = r.local.Round(0)
	r.elapsed, r.counted = c.Elapsed()
	return r
}

// AfterFunc delegates to the base clock. Corrections do not affect its delay.
// Use AtFunc or [timeshim.Wall] for a deadline in wall time.
// The caller owns the returned timer and can stop it to cancel a pending call.
func (c *Clock) AfterFunc(d time.Duration, f func()) timeshim.Timer {
	return timeshim.Or(c.base).AfterFunc(d, f)
}

// WallNow returns Now, the time that alarms wait for.
func (c *Clock) WallNow() time.Time { return c.Now() }

// AtFunc calls f in its own goroutine once Now is at or later, as an alarm of
// [timeshim.Alarms]. A correction takes effect at once.
func (c *Clock) AtFunc(at time.Time, f func()) timeshim.Timer {
	return c.useAlarms().AtFunc(at, f)
}

// OnWake calls f after each Wake, Observe, Restore and Raise until the function
// it returns is called, also if they did not change Now. Alarms on top of the
// clock use it.
func (c *Clock) OnWake(f func()) func() { return c.useAlarms().OnWake(f) }

func (c *Clock) useAlarms() *timeshim.Alarms {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.alarms == nil {
		c.alarms = timeshim.NewAlarms(c.base, c.Now)
	}
	return c.alarms
}

// Wake looks for due alarms now, on the clocks below and above too. Call it
// when the machine wakes up.
func (c *Clock) Wake() {
	if !c.wakeAlarms() {
		timeshim.Wake(timeshim.Or(c.base))
	}
}

// wakeAlarms reports whether the clock has alarms, whose Wake reaches the base.
// It must not run under the lock, because alarms read Now.
func (c *Clock) wakeAlarms() bool {
	c.mu.Lock()
	alarms := c.alarms
	c.mu.Unlock()
	if alarms != nil {
		alarms.Wake()
	}
	return alarms != nil
}

// State is a snapshot for persistence by the caller. Its zero value carries no
// information to restore. Offset at either duration limit marks a potentially
// saturated skew and is only diagnostic.
type State struct {
	Offset   time.Duration `json:"offset_ns"` // skew before applying bounds
	Measured bool          `json:"measured"`  // whether Offset represents a measurement
	Time     int64         `json:"time"`      // estimate in Unix seconds, before applying bounds
	Floor    int64         `json:"floor"`     // trusted lower bound in Unix seconds, 0 if none
}

// State returns the offset, measurement status, estimate, and trusted lower
// bound from one base reading. The initial lower bound is not part of it.
func (c *Clock) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	estimate, measured := c.estimateLocked(now)
	s := State{
		Offset:   estimate.Sub(now.wall),
		Measured: measured,
		Time:     estimate.Unix(),
	}
	if !c.floor.reference.IsZero() {
		s.Floor = c.floor.bound(now).Unix()
	}
	return s
}

// Restore raises the trusted lower bound to the snapshot's Floor. The
// snapshot's Time is an estimate and never becomes a bound. Restore accepts
// the measured offset only if there are no live observations and the base
// clock appears to have kept time since the snapshot: its wall time is not
// before the initial lower bound, which would mean that it was never set, and
// the wall time plus the offset is at or after Time. An offset at a duration
// limit may have saturated, so it is not restored. Use a trusted snapshot.
// Nonpositive or unrepresentable times are ignored.
func (c *Clock) Restore(s State) {
	c.restore(s)
	c.wakeAlarms()
}

func (c *Clock) restore(s State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.read()
	changed := false
	if floor := unixTime(s.Floor); !floor.IsZero() {
		changed = c.raiseLocked(now, floor)
	}
	if len(c.observations) == 0 && c.reusableLocked(s, now) {
		changed = changed || !c.restored || s.Offset != c.restoredOffset
		c.restoredOffset, c.restored = s.Offset, true
	}
	if changed {
		c.signalLocked()
	}
}

func (c *Clock) reusableLocked(s State, now reading) bool {
	at, local := unixTime(s.Time), now.wall
	if !s.Measured || at.IsZero() || s.Offset == math.MinInt64 || s.Offset == math.MaxInt64 {
		return false
	}
	if !c.initialFloor.reference.IsZero() && local.Before(c.initialFloor.bound(now)) {
		return false
	}
	return !local.Add(s.Offset).Before(at)
}

// Changes returns a channel that closes on the next Reset, or when Observe,
// Raise, or Restore first makes a measurement available, changes the
// correction, or raises the trusted lower bound. Obtain the channel before reading Now to subscribe without
// missing a correction between the read and the wait. After a close, call
// Changes again. A subscriber can stop waiting without unregistering. Base
// time may advance or step without a notification. Recompute any absolute
// deadlines on a correction, since existing timers keep their original delays.
// Alarms of AtFunc follow corrections by themselves.
func (c *Clock) Changes() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changes == nil {
		c.changes = make(chan struct{})
	}
	return c.changes
}

func (c *Clock) signalLocked() {
	if c.changes != nil {
		close(c.changes)
		c.changes = nil
	}
}

func unixTime(sec int64) time.Time {
	if sec <= 0 {
		return time.Time{}
	}
	at := time.Unix(sec, 0)
	if at.Before(time.Time{}) { // the internal time representation overflowed
		return time.Time{}
	}
	return at
}
