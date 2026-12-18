package traffic

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
)

func history(id string, from, to time.Time, down int64) *api.ConnectionEvent {
	e := closeAt(id, to, down)
	e.Type = api.ConnectionEventType_CONNECTION_EVENT_NEW
	e.Connection.CreatedAt = from.UnixMilli()
	return e
}
func testStore(t *testing.T) *store {
	t.Helper()
	s, err := openStore(filepath.Join(t.TempDir(), "traffic.db"), "r", "http://seq", 1<<22)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.db.Close() })
	return s
}
func restart(t *testing.T, s *store, m *meter) *meter {
	t.Helper()
	if err := s.save(m); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.load()
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}
func TestCheckpointReplayFence(t *testing.T) {
	s := testStore(t)
	m := newMeter("r", 0)
	old := history("old", start.Add(-time.Second), start, 60)
	m.reset(start, 123, []*api.ConnectionEvent{old})
	m.apply(start, open("paid", start, 30))
	m.apply(start, closeAt("paid", start, 40))
	m = restart(t, s, m)
	later := start.Add(time.Minute)
	short := history("short", start.Add(time.Second), start.Add(2*time.Second), 22)
	long := history("long", start.Add(time.Second), later, 90)
	batch := []*api.ConnectionEvent{old, short, long, history("paid", start, start, 40)}
	m.reset(later, 123, batch)
	m.recoverHistory(later, batch)
	if n, total := reviewSum(m); n != 2 || total != 22 || m.rows[1]["UnallocatedDownload"] != int64(90) || m.rows[1]["DownloadBytes"] != int64(90) || m.rows[0]["Recovered"] != true || m.rows[0]["ConnectionId"] != uint32(0) {
		t.Fatal(m.rows)
	}
	m = restart(t, s, m)
	m.reset(later, 123, batch)
	m.apply(later, open("short", start, 22))
	m.apply(later, closeAt("short", later, 22))
	if len(m.rows) != 0 {
		t.Fatal("replayed", m.rows)
	}
	m.reset(later, 456, batch)
	if len(m.rows) != 0 || len(m.recent) != 0 {
		t.Fatal("history crossed service restart")
	}
	m = restart(t, s, m)
	if len(m.recent) != 0 {
		t.Fatal("old IDs on disk")
	}
}
func TestSnapshotDoesNotRebaseLiveStream(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("a", start, 15))
	later := start.Add(5 * time.Second)
	m.recoverHistory(later, []*api.ConnectionEvent{open("a", start, 35)})
	m.apply(later, update("a", 20))
	m.recoverHistory(later, []*api.ConnectionEvent{history("a", start, later, 42)})
	m.apply(later, closeAt("a", later, 42))
	if n, total := reviewSum(m); n != 1 || total != 42 {
		t.Fatal(m.rows)
	}
}
func TestIncompleteCloseWaitsForTotal(t *testing.T) {
	s := testStore(t)
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("a", start, 10))
	e := closeAt("a", start, 60)
	e.Connection = nil
	m.apply(start, e)
	if len(m.rows) != 0 {
		t.Fatal(m.rows)
	}
	m = restart(t, s, m)
	m.apply(start.Add(time.Second), closeAt("a", start, 60))
	if n, total := reviewSum(m); n != 1 || total != 60 {
		t.Fatal(m.rows)
	}
}

func TestCloseDuringSnapshotCooldown(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("x", start, 10))
	m.needSnapshot = true
	if !m.startSnapshot(start) {
		t.Fatal("first snapshot not started")
	}
	end := start.Add(time.Second)
	e := closeAt("x", end, 60)
	e.Connection = nil
	m.apply(end, e)
	m.snapshotPending = false
	m.recoverHistory(end, nil)
	if m.startSnapshot(end) || !m.startSnapshot(start.Add(snapshotCooldown)) {
		t.Fatal("close must request a new snapshot after cooldown")
	}
	// The next request can only start at +15s, then take almost 8s.
	repair := start.Add(snapshotCooldown + snapshotTimeout)
	m.expireCloses(repair)
	m.snapshotPending = false
	m.recoverHistory(repair, []*api.ConnectionEvent{history("x", start, end, 60)})
	m.apply(repair, closeAt("x", end, 60))
	if n, sum := reviewSum(m); n != 1 || sum != 60 || m.rows[0]["Recovered"] != true || m.rows[0]["Complete"] != true || m.startSnapshot(repair.Add(time.Minute)) {
		t.Fatal(m.rows)
	}
}

func TestCloseWaitSurvivesReconnect(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("x", start, 10))
	e := closeAt("x", start, 60)
	e.Connection = nil
	m.apply(start, e)
	m = restart(t, testStore(t), m)
	m.reset(start.Add(time.Second), 1, nil)
	if !m.startSnapshot(start.Add(time.Second)) || len(m.rows) != 0 {
		t.Fatal("reset lost the pending repair", m.rows)
	}
	m.expireCloses(start.Add(closeWait))
	m.recoverHistory(start.Add(closeWait+time.Second), []*api.ConnectionEvent{history("x", start, start, 60)})
	if n, sum := reviewSum(m); n != 1 || sum != 10 || m.rows[0]["IncompleteReason"] != "missing_total" {
		t.Fatal("close must expire exactly once at the original deadline", m.rows)
	}
}
func TestRecentHistoryBoundedOnDisk(t *testing.T) {
	s := testStore(t)
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	for i := range maxClosed + 32 {
		at := start.Add(time.Duration(i) * time.Millisecond)
		m.remember(strconv.Itoa(i), at.UnixMilli(), at)
	}
	m = restart(t, s, m)
	if len(m.recent) != maxClosed || len(m.closed) != maxClosed || m.recent["0"].until != 0 {
		t.Fatal("history overflow")
	}
	m.recoverHistory(start.Add(time.Minute), []*api.ConnectionEvent{history("0", start, start, 50)})
	if len(m.rows) != 0 {
		t.Fatal("replayed evicted close")
	}
	m.tick(start.Add(2 * time.Hour))
	m = restart(t, s, m)
	if len(m.recent) != 0 || len(m.closed) != 0 {
		t.Fatal("expired IDs remained in checkpoint")
	}
}

func TestOversizeHistoryStillSettlesKnownConnections(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("tracked", start, 2))
	at := start.Add(time.Second)
	batch := []*api.ConnectionEvent{
		history("tracked", start, at, 10), history("outside", at, at, 100),
	}
	paid := history("paid", at, at, 20)
	m.remember("paid", at.UnixMilli(), at)
	for range maxClosed - 1 {
		batch = append(batch, paid)
	}
	batch = append(batch, history("newest", at, at, 30))
	m.recoverHistory(at, batch)
	if n, sum := reviewSum(m); n != 2 || sum != 40 || m.rows[len(m.rows)-1]["Reason"] != "history_capacity" {
		t.Fatal(m.rows)
	}
}

func TestNoHeartbeatAcrossMinuteBoundary(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("x", start, 10))
	m.checkpoint.LastContact = start
	end := start.Add(2 * time.Minute)
	m.tick(end)
	m.reset(end, 1, []*api.ConnectionEvent{open("x", start, 80)})
	m.apply(end, closeAt("x", end, 85))
	if n, sum := reviewSum(m); n != 1 || sum != 15 || m.rows[1]["UnallocatedDownload"] != int64(70) {
		t.Fatal(m.rows)
	}
}

func TestLateTrafficCarriesAcrossReports(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.sample(start, 100, 2*time.Second)
	m.apply(start, open("x", start, 0))
	if m.sample(start.Add(time.Minute), 160, 2*time.Second) {
		t.Fatal("latest sample alone is not a gap")
	}
	if len(m.rows) != 1 || m.rows[0]["UnconfirmedBytes"] != int64(60) {
		t.Fatal(m.rows)
	}
	m.apply(start.Add(time.Minute+time.Second), update("x", 60))
	if m.sample(start.Add(2*time.Minute), 160, 2*time.Second) {
		t.Fatal("late bytes counted as missing")
	}
	if len(m.rows) != 2 || m.rows[1]["MissingBytes"] != int64(0) || m.rows[1]["UnconfirmedBytes"] != int64(0) {
		t.Fatal(m.rows)
	}
}

func TestBaselineOverlapDoesNotMaskLaterLoss(t *testing.T) {
	for _, reset := range []bool{false, true} {
		m := newMeter("r", 1)
		m.reset(start, 1, []*api.ConnectionEvent{open("live", start, 1000)})
		sample := func(sec int, total int64) bool {
			return m.sample(start.Add(time.Duration(sec)*time.Second), total, 2*time.Second)
		}
		if reset {
			sample(-5, 2000)
		}
		// The first status already includes the next connection update.
		sample(0, 1100)
		m.apply(start.Add(time.Second), update("live", 100))
		sample(5, 1100)
		m = restart(t, testStore(t), m)
		for sec := 10; sec <= 60; sec += 5 {
			if sample(sec, 1100) {
				t.Fatal("spurious repair during baseline alignment")
			}
		}
		if m.checkpoint.Quality.Carry != 0 {
			t.Fatalf("reset=%t: stale carry %d", reset, m.checkpoint.Quality.Carry)
		}
		first := m.rows[len(m.rows)-1]
		if first["BaselineOverlapBytes"] != int64(100) || first["ObservedBytes"] != int64(100) || first["KernelBytes"] != int64(0) {
			t.Fatal("overlap must not rewrite raw counters", first)
		}
		if sample(65, 1180) || !sample(70, 1180) {
			t.Fatal("80 missing bytes did not trigger repair after confirmation")
		}
		m.lastSnapshot = start.Add(71 * time.Second)
		sample(120, 1180)
		last := m.rows[len(m.rows)-1]
		if last["MissingBytes"] != int64(80) || last["Coverage"] != float64(0) {
			t.Fatal(last)
		}
	}
}

func TestConnectionUpdateAheadOfStatus(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.sample(start, 1000, time.Second)
	// Both the first and last checks see a lead, but it cleared in between.
	m.apply(start.Add(time.Second), open("a", start.Add(time.Second), 100))
	m.sample(start.Add(5*time.Second), 1000, time.Second)
	m.sample(start.Add(10*time.Second), 1100, time.Second)
	m.apply(start.Add(59*time.Second), update("a", 100))
	m.sample(start.Add(time.Minute), 1100, time.Second)
	if m.checkpoint.Quality.Carry != -100 {
		t.Fatal("a single late status sample must not change the baseline")
	}
	for sec := 65; sec <= 120; sec += 5 {
		if m.sample(start.Add(time.Duration(sec)*time.Second), 1200, time.Second) {
			t.Fatal("normal status lag triggered a repair")
		}
	}
	if m.checkpoint.Quality.Carry != 0 || m.rows[len(m.rows)-1]["MissingBytes"] != int64(0) {
		t.Fatal(m.rows)
	}
}

func TestBaselineOverlapDuringContinuousTraffic(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, []*api.ConnectionEvent{open("live", start, 1000)})
	m.sample(start, 1100, time.Second)
	m.apply(start.Add(time.Second), update("live", 100))
	// Every interval transfers more than the overlap. A newer kernel
	// sample always exceeds the previous observed counter.
	for sec := 5; sec <= 60; sec += 5 {
		at := start.Add(time.Duration(sec) * time.Second)
		m.apply(at, update("live", 500))
		if m.sample(at, 1100+int64(sec)*100, time.Second) {
			t.Fatal("spurious repair while calibrating")
		}
	}
	if m.checkpoint.Quality.Carry != 0 || m.rows[len(m.rows)-1]["BaselineOverlapBytes"] != int64(100) {
		t.Fatal("persistent lead survived a full report", m.rows)
	}
	if m.sample(start.Add(65*time.Second), 7180, time.Second) || !m.sample(start.Add(70*time.Second), 7180, time.Second) {
		t.Fatal("later 80 byte deficit was masked")
	}
}

func TestReconciliation(t *testing.T) {
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	status := func(sec int, v int64) bool {
		return m.sample(start.Add(time.Duration(sec)*time.Second), v, 2*time.Second)
	}
	status(0, 1000)
	m.apply(start, open("a", start, 10))
	m.apply(start, update("a", 10))
	if status(5, 1070) {
		t.Fatal("triggered on single sample")
	}
	if !status(10, 1070) {
		t.Fatal("persistent difference missed")
	}
	m.recoverHistory(start.Add(11*time.Second), []*api.ConnectionEvent{history("b", start.Add(time.Second), start.Add(2*time.Second), 50)})
	m = restart(t, testStore(t), m)
	status(60, 1070)
	last := m.rows[len(m.rows)-1]
	if last["EventID"] != "traffic_reconciliation" || last["KernelBytes"] != int64(70) || last["ObservedBytes"] != int64(70) || last["RecoveredBytes"] != int64(50) || last["MissingBytes"] != int64(0) || last["Coverage"] != float64(100) {
		t.Fatal(last)
	}
	status(65, 1110)
	status(70, 1110)
	m.lastSnapshot = start.Add(71 * time.Second)
	status(120, 1110)
	last = m.rows[len(m.rows)-1]
	if last["MissingBytes"] != int64(40) || last["Coverage"] != float64(0) {
		t.Fatal(m.rows)
	}
	status(180, 1110)
	if m.rows[len(m.rows)-1]["MissingBytes"] != int64(0) {
		t.Fatal("loss repeated")
	}
	status(190, 5)
	if status(195, 5) {
		t.Fatal("kernel reset misclassified")
	}
}
func TestRejectedMinuteAndQueuedClose(t *testing.T) {
	for _, queued := range []bool{true, false} {
		s := testStore(t)
		m := newMeter("r", 1)
		m.apply(start, open("x", start, 100))
		end := start.Add(time.Minute)
		m.tick(end)
		if queued {
			m.apply(end, closeAt("x", end, 150))
		}
		if err := s.save(m); err != nil {
			t.Fatal(err)
		}
		var got []row
		client := &http.Client{Transport: postFunc(func(r *http.Request) (*http.Response, error) {
			var rec row
			if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
				t.Fatal(err)
			}
			code := 201
			if rec["EventID"] == "traffic_minute" {
				code = 400
			} else {
				got = append(got, rec)
			}
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(""))}, nil
		})}
		send := func() {
			if err := s.send(context.Background(), client, "", 1); err != nil {
				t.Fatal(err)
			}
		}
		send()
		if !queued {
			m.apply(end, closeAt("x", end, 150))
			if err := s.save(m); err != nil {
				t.Fatal(err)
			}
		}
		send()
		send()
		if got[0]["Complete"] != false || got[0]["IncompleteReason"] != "seq_rejected" || got[0]["DownloadDelta"] != float64(50) || got[1]["Reason"] != "seq_rejected" {
			t.Fatal(got)
		}
	}
}
