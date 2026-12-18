// Package traffic collects per-connection traffic from the sing-box daemon API.
package traffic

import (
	"math"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/protobuf/proto"
)

const (
	maxActive      = 32768
	maxClosed      = 16384
	maxMetadata    = 16 << 10
	maxAllMetadata = 64 << 20
)

type counters struct{ Up, Down int64 }

func totals(c *api.Connection) counters      { return counters{c.UplinkTotal, c.DownlinkTotal} }
func (v counters) valid() bool               { return v.Up >= 0 && v.Down >= 0 }
func (v counters) minus(b counters) counters { return counters{v.Up - b.Up, v.Down - b.Down} }
func (v counters) plus(b counters) counters  { return counters{v.Up + b.Up, v.Down + b.Down} }

// Observed includes Pending. At close, only the difference from Observed
// is added to the current minute; previously sealed bytes stay sealed.
type track struct {
	Conn                                     *api.Connection
	Minute                                   time.Time
	Observed, Pending, Baseline, Unallocated counters
	Reason                                   string
	CloseAt, WaitUntil                       time.Time
}
type tombstone struct {
	until     int64 // Collector time, only used for TTL.
	createdAt int64 // Daemon time, used to fence replay after eviction.
}
type meter struct {
	instance                      string
	epoch                         int64
	requestedAt                   time.Time
	observedMinute                time.Time
	active                        map[string]*track
	dirty                         map[string]bool
	recent                        map[string]tombstone
	closing                       map[string]bool
	checkpoint                    checkpoint
	needSnapshot, snapshotPending bool
	lastSnapshot                  time.Time
	closed                        []string
	rows                          []row
	limit                         int
	skipped                       int64
	details                       bool
	metadataBytes                 int
}

func newMeter(instance string, epoch int64) *meter {
	return &meter{
		instance: instance, epoch: epoch, limit: maxActive,
		active: make(map[string]*track), dirty: make(map[string]bool),
		recent: make(map[string]tombstone), closing: make(map[string]bool),
	}
}
func (m *meter) forget(now time.Time, reserve int) {
	for len(m.closed) > 0 {
		id := m.closed[0]
		old := m.recent[id]
		if len(m.closed)+reserve <= maxClosed && now.UnixMilli() < old.until {
			break
		}
		// Never replay history older than the IDs that still fit on disk.
		m.checkpoint.Since = max(m.checkpoint.Since, old.createdAt)
		m.dirty[id] = true
		delete(m.recent, id)
		m.closed[0] = ""
		m.closed = m.closed[1:]
	}
}

func (m *meter) remember(id string, createdAt int64, now time.Time) {
	m.forget(now, 1)
	m.recent[id] = tombstone{until: now.Add(time.Hour).UnixMilli(), createdAt: createdAt}
	m.closed = append(m.closed, id)
	m.dirty[id] = true
}

func (m *meter) add(now time.Time, c *api.Connection, cold bool) {
	if c == nil || c.Id == "" || m.active[c.Id] != nil || m.recent[c.Id].until != 0 || c.ClosedAt != 0 {
		return
	}
	size := proto.Size(c)
	if len(m.active) >= m.limit || size > maxMetadata || m.metadataBytes+size > maxAllMetadata || !totals(c).valid() {
		m.skipped++
		return
	}
	s := &track{Conn: c, Minute: now.Truncate(time.Minute), Observed: totals(c)}
	if cold {
		s.Baseline = s.Observed
		s.Reason = "initial_snapshot"
	} else {
		s.Pending = s.Observed
		m.observe(s.Pending, false, false)
	}
	m.metadataBytes += size
	m.active[c.Id] = s
	m.dirty[c.Id] = true
}
func (m *meter) remove(id string) {
	if s := m.active[id]; s != nil {
		m.metadataBytes -= proto.Size(s.Conn)
		delete(m.active, id)
		delete(m.closing, id)
	}
}

func (m *meter) seal(s *track) {
	if s.Pending == (counters{}) {
		return
	}
	m.rows = append(m.rows, m.segment(s, s.Minute, "traffic_minute"))
	s.Pending = counters{}
	m.dirty[s.Conn.Id] = true
}

func (m *meter) advance(s *track, now time.Time) {
	if minute := now.Truncate(time.Minute); minute.After(s.Minute) {
		m.seal(s)
		s.Minute = minute
	}
}
func (m *meter) tick(now time.Time) {
	m.forget(now, 0)
	m.expireCloses(now)
	m.observedMinute = now.Truncate(time.Minute)
	for _, s := range m.active {
		if s.WaitUntil.IsZero() {
			m.advance(s, now)
		}
	}
	if m.skipped > 0 {
		m.gap(now, "capacity_or_invalid_metadata", m.skipped)
		m.skipped = 0
	}
}

func (m *meter) canRecover(c *api.Connection, closedAt int64) bool {
	return m.checkpoint.Since > 0 && c.GetCreatedAt() > m.checkpoint.Since &&
		c.CreatedAt <= closedAt && proto.Size(c) <= maxMetadata && totals(c).valid()
}

func (m *meter) apply(now time.Time, e *api.ConnectionEvent) {
	id := e.Id
	if id == "" {
		id = e.Connection.GetId()
	}
	s := m.active[id]
	switch e.Type {
	case api.ConnectionEventType_CONNECTION_EVENT_NEW:
		if e.Connection.GetClosedAt() != 0 {
			return
		}
		if s == nil {
			// Only reset snapshots establish a baseline. The daemon clock may
			// differ from ours; CreatedAt cannot identify a cold start.
			m.add(now, e.Connection, false)
		}
	case api.ConnectionEventType_CONNECTION_EVENT_UPDATE:
		if s == nil {
			return
		}
		d := counters{e.UplinkDelta, e.DownlinkDelta}
		if d == (counters{}) {
			return
		}
		m.advance(s, now)
		m.dirty[id] = true
		if !d.valid() || s.Observed.Up > math.MaxInt64-d.Up || s.Observed.Down > math.MaxInt64-d.Down {
			s.Reason = "invalid_counter"
			return
		}
		s.Observed = s.Observed.plus(d)
		s.Pending = s.Pending.plus(d)
		m.observe(d, false, false)
	case api.ConnectionEventType_CONNECTION_EVENT_CLOSED:
		if _, settled := m.recent[id]; settled {
			return
		}
		closed := e.ClosedAt
		if closed == 0 {
			closed = e.Connection.GetClosedAt()
		}
		at := now
		if closed != 0 {
			at = time.UnixMilli(closed).UTC()
		}
		if s != nil && e.Connection == nil {
			// The periodic scan can beat a queued CLOSED with final totals.
			if s.WaitUntil.IsZero() {
				s.CloseAt, s.WaitUntil = at, now.Add(closeWait)
				m.closing[id], m.dirty[id] = true, true
			}
			return
		}
		if s == nil {
			// A burst may overflow the daemon's NEW notification channel.
			// A final total spanning minutes is useful for attribution only.
			c := e.Connection
			// An empty initial snapshot has no connection timestamp. If an
			// orphan even closed before we requested the stream, require a
			// confirming history snapshot. Never use receipt time as a cutoff.
			unconfirmed := m.checkpoint.Since == m.epoch && closed < m.requestedAt.UnixMilli()
			if id == "" || c.GetId() != id || unconfirmed || !m.canRecover(c, closed) {
				m.gap(now, "unknown_close", 1)
				m.needSnapshot = true
				return
			}
			start := time.UnixMilli(c.CreatedAt).UTC()
			s = &track{Conn: c, Minute: start.Truncate(time.Minute), Reason: "missing_new"}
			if !s.Minute.Equal(at.Truncate(time.Minute)) {
				m.finish(s, now, at, c, true)
				return
			}
		}
		if closed == 0 {
			s.Reason = "missing_close_time"
		}
		m.finish(s, now, at, e.Connection, false)
	}
}

// reconcile adds only counters not already seen. Do not assign a missed
// interval spanning multiple windows to the last sample's minute.
func (m *meter) reconcile(s *track, at time.Time, c *api.Connection, recovering bool) {
	// An idle minute is still covered by the live subscription. A delayed
	// close can refer to a minute we have already sealed.
	last := s.Minute
	if contact := m.checkpoint.LastContact; !contact.IsZero() && contact.Before(last) && s.Conn.CreatedAt < last.UnixMilli() {
		last = contact.Truncate(time.Minute)
	}
	gap := recovering && at.Truncate(time.Minute).After(last)
	m.advance(s, at)
	if c == nil {
		s.Reason = "missing_total"
		return
	}
	v := totals(c)
	if !v.valid() || !v.minus(s.Observed).valid() {
		s.Reason = "counter_regressed"
		return
	}
	diff := v.minus(s.Observed)
	m.observe(diff, recovering || !s.WaitUntil.IsZero(), gap)
	if gap {
		if diff != (counters{}) {
			s.Unallocated = s.Unallocated.plus(diff)
			s.Reason = "sample_gap"
		}
	} else {
		s.Pending = s.Pending.plus(diff)
	}
	s.Observed = v
}

func (m *meter) expireCloses(now time.Time) {
	for id := range m.closing {
		s := m.active[id]
		if !now.Before(s.WaitUntil) {
			m.finish(s, now, s.CloseAt, nil, false)
		}
	}
}

func (m *meter) finish(s *track, now, at time.Time, c *api.Connection, recovering bool) {
	filled := !s.WaitUntil.IsZero() && c != nil
	m.reconcile(s, at, c, recovering)
	r := m.segment(s, at, "connection_closed")
	if recovering || filled {
		r["Recovered"] = true
		m.checkpoint.Quality.RecoveredConnections++
	}
	r["Complete"] = s.Reason == ""
	if s.Reason != "" {
		r["IncompleteReason"] = s.Reason
		r["BaselineUpload"], r["BaselineDownload"] = s.Baseline.Up, s.Baseline.Down
		r["UnallocatedUpload"], r["UnallocatedDownload"] = s.Unallocated.Up, s.Unallocated.Down
	}
	if c != nil && totals(c).valid() {
		r["UploadBytes"], r["DownloadBytes"] = c.UplinkTotal, c.DownlinkTotal
	}
	m.rows = append(m.rows, r)
	id := s.Conn.Id
	m.remove(id)
	m.remember(id, s.Conn.CreatedAt, now)
}

// A secondary subscription must never advance active cursors. UPDATE on
// the main stream still carries deltas relative to its own earlier samples.
func (m *meter) recoverHistory(now time.Time, events []*api.ConnectionEvent) {
	// The native snapshot lists recent closes oldest first. A custom
	// history ring may exceed our ID budget. Always settle known trackers,
	// but don't create more untracked closes than we can deduplicate.
	cutoff := 0
	if len(events) > maxClosed {
		remaining := maxClosed
		for i := len(events) - 1; i >= 0; i-- {
			if events[i].GetConnection().GetClosedAt() > 0 {
				if remaining == 0 {
					cutoff = i + 1
					break
				}
				remaining--
			}
		}
	}
	var skipped int64
	for i, event := range events {
		c := event.GetConnection()
		if c == nil || c.Id == "" || c.ClosedAt <= 0 || m.recent[c.Id].until != 0 {
			continue
		}
		at := time.UnixMilli(c.ClosedAt).UTC()
		s := m.active[c.Id]
		if s == nil {
			if !m.canRecover(c, c.ClosedAt) {
				continue
			}
			if i < cutoff {
				skipped++
				continue
			}
			s = &track{Conn: c, Minute: time.UnixMilli(c.CreatedAt).UTC().Truncate(time.Minute), Reason: "history_recovered"}
		}
		m.finish(s, now, at, c, true)
	}
	if skipped > 0 {
		m.gap(now, "history_capacity", skipped)
	}
}

// A reset contains both active and historical connections encoded as NEW.
func (m *meter) reset(now time.Time, epoch int64, events []*api.ConnectionEvent) {
	if m.requestedAt.IsZero() {
		m.requestedAt = now
	}
	m.forget(now, 0)
	m.observedMinute = now.Truncate(time.Minute)
	live := make(map[string]bool, len(events))
	if epoch == m.epoch {
		for _, e := range events {
			if c := e.Connection; c != nil {
				live[c.Id] = true
			}
		}
	}
	var lost int64
	for id, s := range m.active {
		if !live[id] {
			if !s.WaitUntil.IsZero() {
				if epoch == m.epoch && now.Before(s.WaitUntil) {
					continue
				}
				m.finish(s, now, s.CloseAt, nil, false)
				continue
			}
			m.seal(s)
			m.remove(id)
			m.remember(id, s.Conn.CreatedAt, now)
			lost++
		}
	}
	if lost > 0 {
		m.gap(now, "tracker_missing", lost)
	}
	cold := epoch != m.epoch || m.checkpoint.Since == 0
	if epoch != m.epoch {
		m.epoch = epoch
		clear(m.recent)
		m.closed = nil
		m.checkpoint = checkpoint{}
	}
	// A first snapshot can settle known legacy trackers, never unknown history.
	m.recoverHistory(now, events)
	if cold {
		// A reset has no server-side snapshot timestamp. All connections
		// already visible are accounted for by this frame. Bound replay by
		// its latest daemon timestamp, never the (later) local receipt time.
		m.checkpoint.Since = epoch
		for _, e := range events {
			c := e.GetConnection()
			m.checkpoint.Since = max(m.checkpoint.Since, c.GetCreatedAt(), c.GetClosedAt())
		}
	}
	for _, e := range events {
		c := e.GetConnection()
		if c == nil || c.ClosedAt != 0 || m.recent[c.Id].until != 0 {
			continue
		}
		if s := m.active[c.Id]; s != nil {
			m.reconcile(s, now, c, true)
			m.dirty[c.Id] = true
			continue
		}
		m.add(now, c, true)
		if s := m.active[c.Id]; s != nil && !cold && c.CreatedAt > m.checkpoint.Since {
			// Opened during the outage. Only a single minute can be attributed.
			s.Baseline, s.Observed, s.Reason = counters{}, counters{}, ""
			s.Minute = time.UnixMilli(c.CreatedAt).UTC().Truncate(time.Minute)
			m.reconcile(s, now, c, true)
		}
	}
}
