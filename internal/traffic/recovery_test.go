package traffic

import (
	"context"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

func reviewSum(m *meter) (n int, total int64) {
	for _, row := range m.rows {
		if v, ok := row["DownloadDelta"].(int64); ok {
			total += v
		}
		if row["EventID"] == "connection_closed" {
			n++
		}
	}
	return
}

func TestIdleCloseAcrossMinute(t *testing.T) {
	ref := time.Date(2026, 12, 17, 10, 0, 10, 0, time.UTC)
	for _, reconnect := range []bool{false, true} {
		m := newMeter("r", 1)
		m.reset(ref, 1, nil)
		m.apply(ref, open("a", ref, 100))
		m.tick(ref.Add(50 * time.Second))
		end := ref.Add(109*time.Second + 900*time.Millisecond)
		if !reconnect {
			m.tick(end.Add(200 * time.Millisecond))
		} else {
			m.reset(end.Add(-3*time.Second), 1, []*api.ConnectionEvent{open("a", ref, 150)})
		}
		c := closeAt("a", end, 150)
		c.Connection.CreatedAt = ref.UnixMilli()
		m.apply(end.Add(250*time.Millisecond), c)
		row := m.rows[len(m.rows)-1]
		_, sum := reviewSum(m)
		if sum != 150 || row["Complete"] != true || row["DownloadDelta"] != int64(50) {
			t.Errorf("reconnect=%t sum=%d rows=%v", reconnect, sum, m.rows)
		}
	}
}

func TestLiveCountersWithClockSkew(t *testing.T) {
	local := time.Date(2026, 12, 17, 10, 1, 1, 0, time.UTC)
	for _, offset := range []time.Duration{0, 5 * time.Second, 65 * time.Second, -65 * time.Second} {
		remote := local.Add(-offset)
		m := newMeter("r", 1)
		m.reset(local.Add(-time.Minute), 1, nil)
		m.apply(local, open("id", remote, 20))
		c := closeAt("id", remote.Add(time.Second), 50)
		c.Connection.CreatedAt = remote.UnixMilli()
		m.apply(local.Add(time.Second), c)
		r := m.rows[len(m.rows)-1]
		_, sum := reviewSum(m)
		if sum != 50 || r["Complete"] != true {
			t.Errorf("skew=%v sum=%d rows=%v", offset, sum, m.rows)
		}
	}
}

func TestRecoveryDuringInitialSnapshot(t *testing.T) {
	// The daemon takes the snapshot at t=0. A connection opens at +20ms,
	// before the collector receives the snapshot at +50ms.
	local := start.Truncate(time.Minute).Add(10 * time.Second)
	received := local.Add(50 * time.Millisecond)
	for _, skew := range []time.Duration{0, -30 * time.Second, 30 * time.Second} {
		remote := local.Add(skew)
		from, to := remote.Add(20*time.Millisecond), remote.Add(30*time.Millisecond)
		old := history("old", remote.Add(-2*time.Second), remote.Add(-time.Second), 100)
		brief := history("brief", from, to, 80)
		for _, mode := range []string{"close", "history", "resume"} {
			m := newMeter("r", 0)
			epoch := remote.Add(-time.Hour).UnixMilli()
			m.reset(received, epoch, []*api.ConnectionEvent{old})
			switch mode {
			case "close":
				e := closeAt("brief", to, 80)
				e.Connection.CreatedAt = from.UnixMilli()
				m.apply(received, e)
			case "history":
				m = restart(t, testStore(t), m)
				m.reset(received.Add(time.Second), epoch, []*api.ConnectionEvent{old, brief})
			case "resume":
				m.reset(received.Add(time.Second), epoch, []*api.ConnectionEvent{old, open("brief", from, 70)})
				if s := m.active["brief"]; s == nil || s.Baseline.Down != 0 || s.Observed.Down != 70 {
					t.Fatalf("skew=%v missed traffic classified as a cold baseline: %+v", skew, s)
				}
				m.apply(received.Add(2*time.Second), closeAt("brief", remote.Add(2*time.Second), 80))
			}
			m.recoverHistory(received.Add(3*time.Second), []*api.ConnectionEvent{old, brief})
			n, sum := reviewSum(m)
			if mode == "resume" && from.Truncate(time.Minute).Before(received.Truncate(time.Minute)) {
				// An interruption straddling a minute cannot be assigned to one bucket.
				if n != 1 || m.rows[0]["UnallocatedDownload"] != int64(70) {
					t.Fatal(m.rows)
				}
				sum += 70
			}
			if n != 1 || sum != 80 || m.rows[0]["TrackerId"] != "brief" {
				t.Errorf("skew=%v mode=%s got closes=%d bytes=%d", skew, mode, n, sum)
			}
		}
	}
}

func TestRecoveryAfterEmptySnapshot(t *testing.T) {
	for _, liveClose := range []bool{false, true} {
		m := newMeter("r", 0)
		m.requestedAt = start
		m.reset(start.Add(50*time.Millisecond), start.Add(-time.Hour).UnixMilli(), nil)
		from, to := start.Add(20*time.Millisecond), start.Add(30*time.Millisecond)
		if liveClose {
			e := closeAt("brief", to, 80)
			e.Connection.CreatedAt = from.UnixMilli()
			m.apply(start.Add(60*time.Millisecond), e)
		} else {
			m.recoverHistory(start.Add(time.Second), []*api.ConnectionEvent{history("brief", from, to, 80)})
		}
		if n, sum := reviewSum(m); n != 1 || sum != 80 {
			t.Fatal(m.rows)
		}
	}
}

func TestExpiredIDUsesDaemonTime(t *testing.T) {
	for _, skew := range []time.Duration{-30 * time.Second, 30 * time.Second} {
		local := start.Truncate(time.Minute).Add(10 * time.Second)
		remote := local.Add(skew)
		m := newMeter("r", 0)
		m.reset(local, remote.Add(-time.Hour).UnixMilli(), nil)
		m.apply(local, open("paid", remote, 5))
		m.apply(local.Add(time.Second), closeAt("paid", remote.Add(time.Second), 15))
		m = restart(t, testStore(t), m)
		now := local.Add(time.Hour + 2*time.Second)
		m.tick(now)
		m.recoverHistory(now, []*api.ConnectionEvent{
			history("paid", remote, remote.Add(time.Second), 15),
			history("missed", remote.Add(2*time.Second), remote.Add(3*time.Second), 40),
		})
		if n, sum := reviewSum(m); n != 1 || sum != 40 {
			t.Errorf("skew=%v got closes=%d bytes=%d", skew, n, sum)
		}
	}
}

func TestLivePairDuringSnapshot(t *testing.T) {
	d, err := openStore(filepath.Join(t.TempDir(), "r.db"), "r", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer d.db.Close()
	m := newMeter("r", 1)
	m.reset(start.Add(-time.Second), 1, nil)
	m.apply(start, open("old", start, 60))
	m.apply(start, closeAt("old", start, 60))
	if err := d.save(m); err != nil {
		t.Fatal(err)
	}
	m, err = d.load()
	if err != nil {
		t.Fatal(err)
	}
	old := closeAt("old", start, 60)
	old.Type = 0
	young := closeAt("young", start.Add(time.Second), 40)
	young.Type = 0
	m.reset(start.Add(2*time.Second), 1, []*api.ConnectionEvent{old, young})
	m.apply(start.Add(2*time.Second), open("young", start.Add(time.Second), 40))
	m.apply(start.Add(2*time.Second), closeAt("young", start.Add(time.Second), 40))
	n, sum := reviewSum(m)
	if n != 1 || sum != 40 {
		t.Fatalf("want only the new connection, got %v", m.rows)
	}
}

type reviewedDaemon struct {
	daemon
	ready atomic.Bool
}

func (d *reviewedDaemon) GetStartedAt(context.Context, *emptypb.Empty) (*api.StartedAt, error) {
	if d.ready.Load() {
		return &api.StartedAt{StartedAt: 42}, nil
	}
	return &api.StartedAt{StartedAt: time.Time{}.UnixMilli()}, nil
}

func (d *reviewedDaemon) SubscribeConnections(r *api.SubscribeConnectionsRequest, g grpc.ServerStreamingServer[api.ConnectionEvents]) error {
	d.ready.Store(true)
	return d.daemon.SubscribeConnections(r, g)
}

func TestDaemonStartTimeAfterSnapshot(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	api.RegisterStartedServiceServer(srv, &reviewedDaemon{daemon: daemon{t: t}})
	go srv.Serve(l)
	defer srv.Stop()
	s, err := openStore(filepath.Join(t.TempDir(), "x"), "r", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = s.session(ctx, Endpoint{"http://" + l.Addr().String(), "test"}, Options{Interval: 2 * time.Second})
	m, loadErr := s.load()
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if m.epoch != 42 {
		t.Fatalf("persisted epoch=%d, want 42, session end=%v", m.epoch, err)
	}
}

func TestIdleCheckpointDuringReconnect(t *testing.T) {
	s, err := openStore(filepath.Join(t.TempDir(), "queue.db"), "r", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	m := newMeter("r", 1)
	m.reset(start, 1, nil)
	m.apply(start, open("idle", start, 100))
	m.tick(start.Add(time.Minute))
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	now := start.Add(2 * time.Minute)
	m.tick(now)
	if len(m.dirty) != 0 || len(m.rows) != 0 {
		t.Fatal("idle tracker rewritten")
	}
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	m, err = s.load()
	if err != nil {
		t.Fatal(err)
	}
	m.reset(now.Add(time.Second), 1, []*api.ConnectionEvent{open("idle", start, 150)})
	m.apply(now.Add(2*time.Second), closeAt("idle", now.Add(2*time.Second), 150))
	if len(m.rows) != 1 || m.rows[0]["DownloadDelta"] != int64(50) || m.rows[0]["Complete"] != true {
		t.Fatal(m.rows)
	}
}

func TestSeqTrailingSlash(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x")
	s, err := openStore(name, "r", "http://seq/", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	s.db.Close()
	s, err = openStore(name, "r", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	s.db.Close()
}
