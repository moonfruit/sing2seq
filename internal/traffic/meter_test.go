package traffic

import (
	"runtime"
	"strconv"
	"testing"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
)

func open(id string, at time.Time, down int64) *api.ConnectionEvent {
	host := "sniff.example.org"
	zero := uint32(0)
	return &api.ConnectionEvent{Id: id, Connection: &api.Connection{Id: id, CreatedAt: at.UnixMilli(), DownlinkTotal: down, Source: "[::1]:999", Destination: "127.0.0.1:443", Domain: "cdn.example.org", SniffHost: &host, LogId: &zero, Rule: "domain", ChainList: []string{"hk", "select"}, Outbound: "hk", ProcessInfo: &api.ProcessInfo{ProcessPath: "/Applications/Foo.app/Contents/MacOS/bin"}}}
}
func update(id string, down int64) *api.ConnectionEvent {
	return &api.ConnectionEvent{Id: id, Type: api.ConnectionEventType_CONNECTION_EVENT_UPDATE, DownlinkDelta: down}
}
func closeAt(id string, at time.Time, down int64) *api.ConnectionEvent {
	e := open(id, at, down)
	e.Type = api.ConnectionEventType_CONNECTION_EVENT_CLOSED
	e.ClosedAt = at.UnixMilli()
	e.Connection.ClosedAt = e.ClosedAt
	return e
}

var start = time.Date(2026, 1, 1, 23, 59, 40, 0, time.UTC)

func TestHybridMidnight(t *testing.T) {
	m := newMeter("mac", 100)
	m.apply(start, open("A", start, 20))
	m.apply(start, update("A", 10))
	next := start.Add(20 * time.Second)
	m.apply(next, update("A", 50))
	last := next.Add(75 * time.Second)
	m.apply(last, update("A", 6))
	m.apply(last, closeAt("A", last, 90))
	m.apply(last, open("B", last, 0))
	m.apply(last, closeAt("B", last, 5))
	m.apply(last, closeAt("B", last, 5))
	if len(m.active) != 0 || len(m.rows) != 4 {
		t.Fatal(m.rows)
	}
	for i, want := range []int64{30, 50, 10, 5} {
		r := m.rows[i]
		if r["DownloadDelta"] != want || r["UploadDelta"] != int64(0) || r["Target"] != "cdn.example.org" || r["RootDomain"] != "example.org" || r["App"] != "Foo" || r["SourceIP"] != "::1" || r["ConnectionId"] != uint32(0) || r["RouteOutbound"] != "select" || r["Outbound"] != "hk" {
			t.Fatal(r)
		}
		if i < 2 && (r["EventID"] != "traffic_minute" || r["DownloadBytes"] != nil) {
			t.Fatal(r)
		}
	}
	if m.rows[0]["@t"] != "2026-01-01T23:59:00Z" || m.rows[2]["DownloadBytes"] != int64(90) || m.rows[2]["Complete"] != true {
		t.Fatal(m.rows)
	}
}
func TestColdStartAndRecovery(t *testing.T) {
	m := newMeter("r", 100)
	historic := closeAt("old", start, 400)
	historic.Type = 0
	m.reset(start, 100, []*api.ConnectionEvent{open("live", start, 120), historic})
	m.apply(start, update("live", 12))
	later := start.Add(2 * time.Minute)
	m.reset(later, 100, []*api.ConnectionEvent{open("live", start, 200), historic})
	m.apply(later, closeAt("live", later, 208))
	var sum int64
	for _, r := range m.rows {
		if v, ok := r["DownloadDelta"].(int64); ok {
			sum += v
		}
	}
	last := m.rows[len(m.rows)-1]
	if sum != 20 || last["BaselineDownload"] != int64(120) || last["UnallocatedDownload"] != int64(68) || last["Complete"] != false {
		t.Fatal(m.rows)
	}
}
func TestIdleMissingAndRegressed(t *testing.T) {
	m := newMeter("r", 100)
	m.apply(start, open("idle", start, 8))
	m.tick(start.Add(time.Minute))
	m.tick(start.Add(2 * time.Minute))
	m.apply(start.Add(3*time.Minute), closeAt("idle", start.Add(3*time.Minute), 8))
	if len(m.rows) != 2 || m.rows[1]["DownloadDelta"] != int64(0) {
		t.Fatal(m.rows)
	}
	for _, missing := range []bool{false, true} {
		m = newMeter("r", 100)
		m.apply(start, open("x", start, 7))
		e := closeAt("x", start, 2)
		if missing {
			e.Connection = nil
		}
		m.apply(start, e)
		m.expireCloses(start.Add(closeWait))
		if len(m.active) > 0 || m.rows[0]["Complete"] != false || m.rows[0]["DownloadDelta"] != int64(7) {
			t.Fatal(m.rows)
		}
	}
}
func TestResetClosesOnceAndRestart(t *testing.T) {
	m := newMeter("r", 100)
	m.apply(start, open("x", start, 7))
	e := closeAt("x", start, 12)
	e.Type = 0
	m.reset(start, 100, []*api.ConnectionEvent{e})
	m.reset(start, 100, []*api.ConnectionEvent{e})
	if len(m.rows) != 1 || m.rows[0]["DownloadDelta"] != int64(12) {
		t.Fatal(m.rows)
	}
	m.apply(start, open("y", start, 7))
	m.reset(start, 101, nil)
	if m.epoch != 101 || len(m.active) != 0 || m.rows[len(m.rows)-1]["EventID"] != "collector_gap" {
		t.Fatal(m.rows)
	}
}

func TestCloseWithoutNewAndDelayedClose(t *testing.T) {
	for _, missed := range []bool{false, true} {
		m := newMeter("r", 100)
		m.reset(start, 100, nil)
		at := start.Add(19 * time.Second)
		if !missed {
			m.apply(start, open("live", start, 0))
		}
		m.tick(start.Add(21 * time.Second))
		e := closeAt("live", at, 42)
		e.Connection.CreatedAt = start.UnixMilli()
		m.apply(start.Add(22*time.Second), e)
		m.apply(start.Add(23*time.Second), e)
		if len(m.rows) != 1 || m.rows[0]["DownloadDelta"] != int64(42) || m.rows[0]["@t"] != stamp(at) {
			t.Fatal(missed, m.rows)
		}
	}
}
func TestDoNotReplayUnknownHistory(t *testing.T) {
	m := newMeter("r", 100)
	m.reset(start, 100, nil)
	e := closeAt("stale", start.Add(-time.Minute), 42)
	m.apply(start, e)
	if len(m.rows) != 1 || m.rows[0]["EventID"] != "collector_gap" {
		t.Fatal(m.rows)
	}
}

func TestBoundedConnectionsAndPrivateDetails(t *testing.T) {
	m := newMeter("r", 1)
	m.limit = 1
	m.apply(start, open("A", start, 7))
	m.apply(start, open("B", start, 5))
	if len(m.active) != 1 || m.skipped != 1 {
		t.Fatal(m.active)
	}
	m.apply(start, closeAt("A", start, 9))
	if _, ok := m.rows[0]["ProcessPath"]; ok {
		t.Fatal("path should be opt-in")
	}
	m.details = true
	m.apply(start, open("C", start, 1))
	m.apply(start, closeAt("C", start, 2))
	if m.rows[1]["ProcessPath"] != "/Applications/Foo.app/Contents/MacOS/bin" {
		t.Fatal(m.rows)
	}
	m.tick(start.Add(2 * time.Hour))
	if len(m.active) != 0 || len(m.recent) != 0 || len(m.closed) != 0 || m.metadataBytes != 0 {
		t.Fatal("retained state")
	}
}
func BenchmarkShortConnections(b *testing.B) {
	m := newMeter("r", 1)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		id := strconv.Itoa(i)
		m.apply(start, open(id, start, 2))
		m.apply(start, closeAt(id, start, 5))
		if len(m.rows) == 200 {
			clear(m.dirty)
			m.rows = nil
		}
	}
	if len(m.active) != 0 || len(m.recent) > maxClosed || len(m.closed) > maxClosed || m.metadataBytes != 0 {
		b.Fatal("retained connection state")
	}
	b.ReportMetric(float64(len(m.recent)), "tombstones")
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	b.ReportMetric(float64(mem.HeapAlloc)/(1<<20), "MiB-live-heap")
	runtime.KeepAlive(m)
}

func TestLongStreamAccounting(t *testing.T) {
	m := newMeter("r", 55)
	m.apply(start, open("x", start, 0))
	var up, down int64
	for i := range 1440 {
		at := start.Add(time.Duration(i) * time.Minute)
		m.tick(at)
		d := update("x", 3)
		d.UplinkDelta = 2
		m.apply(at, d)
	}
	m.apply(start.Add(1440*time.Minute), closeBoth("x", start.Add(1440*time.Minute), 2883, 4325))
	for _, r := range m.rows {
		up += r["UploadDelta"].(int64)
		down += r["DownloadDelta"].(int64)
	}
	if up != 2883 || down != 4325 || len(m.rows) != 1441 || len(m.active) != 0 {
		t.Fatal(up, down, len(m.rows))
	}
}
func closeBoth(id string, at time.Time, up, down int64) *api.ConnectionEvent {
	e := closeAt(id, at, down)
	e.Connection.UplinkTotal = up
	return e
}
