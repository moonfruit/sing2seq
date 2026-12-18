package traffic

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestLoadLegacySettledID(t *testing.T) {
	s := testStore(t)
	until := start.Add(time.Hour)
	err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(settled).Put([]byte("old"), number(uint64(until.UnixMilli())))
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.load()
	if err != nil {
		t.Fatal(err)
	}
	if m.recent["old"].until != until.UnixMilli() {
		t.Fatal("lost legacy ID")
	}
	m.forget(until, 0)
	if len(m.recent) != 0 || m.checkpoint.Since != start.UnixMilli() {
		t.Fatal("legacy eviction did not preserve the old cutoff")
	}
}

func TestRestartBeforeAck(t *testing.T) {
	name := filepath.Join(t.TempDir(), "data.db")
	s, err := openStore(name, "mac", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter("mac", 123)
	m.apply(start, open("x", start, 30))
	m.apply(start.Add(time.Minute), update("x", 7))
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	s.db.Close()
	s, err = openStore(name, "mac", "http://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	m, err = s.load()
	if err != nil {
		t.Fatal(err)
	}
	if m.epoch != 123 || len(m.active) != 1 {
		t.Fatal(m)
	}
	last := start.Add(time.Minute)
	m.apply(last, closeAt("x", last, 42))
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	b, err := s.batch(200)
	if err != nil || len(b.keys) != 2 {
		t.Fatal(err, b)
	}
	for i, str := range strings.Split(string(b.body), "\n") {
		var r map[string]any
		if json.Unmarshal([]byte(str), &r) != nil || r["DownloadDelta"] != []float64{30, 12}[i] {
			t.Fatal(str)
		}
	}
	if err = s.ack(b, false); err != nil {
		t.Fatal(err)
	}
	b, err = s.batch(200)
	if err != nil || len(b.keys) != 0 {
		t.Fatal(err, b)
	}
	m, err = s.load()
	if err != nil || len(m.active) != 0 {
		t.Fatal(err, m)
	}
}

type postFunc func(*http.Request) (*http.Response, error)

func (fn postFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func TestRetryAndQuota(t *testing.T) {
	s, err := openStore(filepath.Join(t.TempDir(), "test.db"), "mac", "https://seq", 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	m := newMeter("mac", 123)
	m.rows = []row{{"Source": "test"}, {"TooBig": strings.Repeat("x", 1500)}}
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	b, err := s.batch(200)
	if err != nil || len(b.keys) != 1 || b.drops != 1 {
		t.Fatal(err, b)
	}
	attempts := 0
	client := &http.Client{Transport: postFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		if r.Header.Get("X-Seq-ApiKey") != "key" || r.URL.Path != "/ingest/clef" {
			t.Error("bad request")
		}
		if attempts == 1 {
			return nil, errors.New("offline")
		}
		return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	if err = s.send(context.Background(), client, "key", 200); err == nil {
		t.Fatal("lost failure")
	}
	if err = s.send(context.Background(), client, "key", 200); err != nil {
		t.Fatal(err)
	}
	b, err = s.batch(200)
	if err != nil || len(b.keys) != 0 || attempts != 2 {
		t.Fatal(b, err)
	}
}

func TestDroppedMinuteMarksEventuallyClosedIncomplete(t *testing.T) {
	db, err := openStore(filepath.Join(t.TempDir(), "queue.db"), "mac", "https://seq", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.db.Close()
	m := newMeter("mac", 123)
	m.apply(start, open("A", start, 30))
	later := start.Add(time.Minute)
	m.tick(later)
	if err = db.save(m); err != nil {
		t.Fatal(err)
	}
	m, err = db.load()
	if err != nil {
		t.Fatal(err)
	}
	m.apply(later, closeAt("A", later, 40))
	r := m.rows[0]
	if r["Complete"] != false || r["UnallocatedDownload"] != int64(30) || r["DownloadDelta"] != int64(10) {
		t.Fatal(r)
	}
}

func TestQueueHealth(t *testing.T) {
	s, err := openStore(filepath.Join(t.TempDir(), "db"), "mac", "http://seq", 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	m := newMeter("mac", 123)
	m.apply(start, open("A", start, 11))
	m.tick(start.Add(time.Minute))
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	status := row{}
	if err = s.health(status, start.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if status["QueueBytes"].(uint64) == 0 || status["OldestEventAgeSeconds"] != int64(100) {
		t.Fatal(status)
	}
}

func TestPermanentFailureSplitsBatch(t *testing.T) {
	s, err := openStore(filepath.Join(t.TempDir(), "queue.db"), "test", "https://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	m := newMeter("test", 123)
	m.rows = []row{{"bad": true}, {"ok": true}}
	if err = s.save(m); err != nil {
		t.Fatal(err)
	}
	var accepted []string
	client := &http.Client{Transport: postFunc(func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		code := 201
		if strings.Contains(string(b), "bad") {
			code = 400
		} else {
			accepted = append(accepted, string(b))
		}
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	for range 3 {
		if err = s.send(context.Background(), client, "", 200); err != nil {
			t.Fatal(err)
		}
	}
	if len(accepted) != 2 || accepted[0] != "{\"ok\":true}" || !strings.Contains(accepted[1], "seq_rejected") {
		t.Fatal(accepted)
	}
}
func TestDiskReserve(t *testing.T) {
	if err := checkAvailable(100 << 20); err != nil {
		t.Fatal(err)
	}
	if err := checkAvailable(2 << 20); err == nil {
		t.Fatal("unsafe write when nearly full")
	}
}
