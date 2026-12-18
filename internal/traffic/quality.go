package traffic

import "time"

// Since is an exclusive creation-time cutoff on the daemon's clock.
// LastContact, like the minute buckets, uses the collector's clock.
type checkpoint struct {
	Since       int64
	LastContact time.Time
	Quality     accounting
}

// Observed includes pending bytes, recovered totals and bytes for which no
// unique minute is known. Each counter update is counted once, before delivery.
type accounting struct {
	From, ProbeAt                                          time.Time
	Base, Last, Probe, Carry                               int64
	ProbeObserved, MinLead, BaselineOverlap                int64
	Observed, Recovered, Unallocated, RecoveredConnections int64
}

func (m *meter) observe(v counters, recovered, unallocated bool) {
	q := &m.checkpoint.Quality
	n := v.Up + v.Down
	q.Observed += n
	if recovered {
		q.Recovered += n
	}
	if unallocated {
		q.Unallocated += n
	}
}

// The first status can already include bytes still in flight on the
// connection stream. Only adjust the balance, never either raw counter.
func (q *accounting) align(now time.Time, delta int64) {
	available := delta + q.Carry
	// Even the newer kernel sample cannot cover the previous observation.
	q.BaselineOverlap = max(q.BaselineOverlap, q.ProbeObserved-available)

	// Under steady load the next sample may always cover the prior one.
	// At rollover, remove only the lead present at every probe. A single
	// observation at the window boundary may just be stream reordering.
	lead := max(0, q.Observed-available)
	if q.ProbeAt.Equal(q.From) && q.Carry >= 0 {
		q.MinLead = lead
		return
	}
	q.MinLead = min(q.MinLead, lead)
	if now.Sub(q.From) >= time.Minute {
		q.BaselineOverlap = max(q.BaselineOverlap, q.MinLead)
	}
}

// Status and connection updates use different streams. Do not declare the
// latest sample lost: an older kernel reading must still exceed everything
// received up to now. Carry in-flight differences across report boundaries.
func (m *meter) sample(now time.Time, kernel int64, interval time.Duration) bool {
	q := &m.checkpoint.Quality
	if q.From.IsZero() || kernel < q.Last {
		if !q.From.IsZero() {
			m.gap(now, "kernel_counter_reset", 1)
		}
		*q = accounting{From: now, Base: kernel, Last: kernel, Probe: kernel, ProbeAt: now}
		return false
	}
	q.Last = kernel
	delta := kernel - q.Base
	var confirmed int64
	check := now.Sub(q.ProbeAt) >= min(time.Minute, max(2*interval, time.Second))
	if check {
		q.align(now, delta)
		confirmed = max(0, q.Probe-q.Base+q.Carry+q.BaselineOverlap-q.Observed)
		q.Probe, q.ProbeObserved, q.ProbeAt = kernel, q.Observed, now
	}
	if now.Sub(q.From) < time.Minute || !check {
		return confirmed > 0
	}
	// Delay this report by a sample if it would race the first repair.
	if confirmed > 0 && (m.snapshotPending || m.lastSnapshot.Before(q.From)) {
		return !m.snapshotPending
	}
	balance := delta + q.Carry + q.BaselineOverlap - q.Observed
	missing := confirmed
	if missing > 0 {
		m.gap(now, "unaccounted_bytes", 1)
		m.rows[len(m.rows)-1]["MissingBytes"] = missing
	}
	coverage := 100.0
	if missing > 0 {
		coverage = 100 * (1 - float64(missing)/float64(delta+max(0, q.Carry)))
	}
	m.rows = append(m.rows, row{
		"@t": stamp(now), "@mt": "Traffic coverage {Coverage}% ({MissingBytes} missing bytes)",
		"Source": "sing2seq", "EventID": "traffic_reconciliation", "Instance": m.instance,
		"ServiceStartedAt": m.epoch, "WindowStart": stamp(q.From), "WindowSeconds": now.Sub(q.From).Seconds(),
		"KernelBytes": delta, "ObservedBytes": q.Observed, "RecoveredBytes": q.Recovered,
		"RecoveredConnections": q.RecoveredConnections, "UnallocatedBytes": q.Unallocated,
		"CarriedBytes": q.Carry, "BaselineOverlapBytes": q.BaselineOverlap,
		"UnconfirmedBytes": max(0, balance-missing),
		"MissingBytes":     missing, "Coverage": coverage,
	})
	carry := balance - missing
	*q = accounting{
		From: now, Base: kernel, Last: kernel, Probe: kernel, ProbeAt: now,
		Carry: carry, MinLead: max(0, -carry),
	}
	return false
}
