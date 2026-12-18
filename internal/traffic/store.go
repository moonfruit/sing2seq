package traffic

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/moonfruit/sing2seq/internal/ingest"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

const maxBatchBytes = 1 << 20

var (
	meta          = []byte("meta")
	queue         = []byte("events")
	states        = []byte("trackers")
	settled       = []byte("settled")
	delivery      = []byte("delivery")
	rejectKey     = []byte("rejected")
	checkpointKey = []byte("checkpoint")
	sizeKey       = []byte("bytes")
	dropKey       = []byte("lost")
	epochKey      = []byte("epoch")
	minuteKey     = []byte("observed-minute")
)

func number(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }
func value(b *bolt.Bucket, k []byte) uint64 {
	if v := b.Get(k); len(v) == 8 {
		return binary.BigEndian.Uint64(v)
	}
	return 0
}

type store struct {
	db            *bolt.DB
	instance, url string
	limit         uint64
	wake          chan struct{}
}

func openStore(name, instance, url string, limit uint64) (*store, error) {
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(name, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	url = strings.TrimRight(url, "/")
	err = db.Update(func(tx *bolt.Tx) error {
		for _, k := range [][]byte{meta, queue, states, settled, delivery} {
			if _, err := tx.CreateBucketIfNotExists(k); err != nil {
				return err
			}
		}
		b := tx.Bucket(meta)
		scope := instance + "\x00" + url
		key := []byte("scope")
		if v := b.Get(key); v != nil && strings.TrimRight(string(v), "/") != scope {
			return errors.New("traffic database belongs to another instance or Seq destination")
		}
		return b.Put(key, []byte(scope))
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &store{db, instance, url, limit, make(chan struct{}, 1)}, nil
}
func (s *store) load() (*meter, error) {
	m := newMeter(s.instance, 0)
	err := s.db.View(func(tx *bolt.Tx) error {
		m.epoch = int64(value(tx.Bucket(meta), epochKey))
		if ms := value(tx.Bucket(meta), minuteKey); ms != 0 {
			m.observedMinute = time.UnixMilli(int64(ms)).UTC()
		}
		if raw := tx.Bucket(meta).Get(checkpointKey); raw != nil {
			if err := json.Unmarshal(raw, &m.checkpoint); err != nil {
				return err
			}
		}
		if err := tx.Bucket(settled).ForEach(func(k, v []byte) error {
			if (len(v) != 8 && len(v) != 16) || len(m.closed) >= maxClosed {
				return errors.New("invalid recent tracker history")
			}
			until := int64(binary.BigEndian.Uint64(v))
			// Legacy entries only recorded expiry. Retain their original
			// conservative cutoff until they age out.
			createdAt := until - time.Hour.Milliseconds()
			if len(v) == 16 {
				createdAt = int64(binary.BigEndian.Uint64(v[8:]))
			}
			id := string(k)
			m.recent[id] = tombstone{until: until, createdAt: createdAt}
			m.closed = append(m.closed, id)
			return nil
		}); err != nil {
			return err
		}
		sort.Slice(m.closed, func(i, j int) bool { return m.recent[m.closed[i]].until < m.recent[m.closed[j]].until })
		return tx.Bucket(states).ForEach(func(k, v []byte) error {
			var st track
			if err := json.Unmarshal(v, &st); err != nil {
				return err
			}
			if st.Conn == nil || st.Conn.Id != string(k) || len(m.active) >= maxActive {
				return errors.New("invalid traffic checkpoint")
			}
			m.metadataBytes += proto.Size(st.Conn)
			if m.metadataBytes > maxAllMetadata {
				return errors.New("oversized traffic checkpoint")
			}
			// A single cursor covers idle trackers without rewriting them all
			// every minute. Never move pending bytes into a newer window.
			if !st.WaitUntil.IsZero() {
				m.closing[string(k)] = true
			} else if st.Pending == (counters{}) && st.Minute.Before(m.observedMinute) {
				st.Minute = m.observedMinute
			}
			m.active[string(k)] = &st
			return nil
		})
	})
	return m, err
}

func checkAvailable(bytes uint64) error {
	if bytes < 32<<20 {
		return errors.New("less than 32 MiB free on traffic database volume")
	}
	return nil
}

// Commit queued segments and their accounting cursors in the same transaction.
// A failed commit terminates this session; the next session reloads from disk.
func (s *store) save(m *meter) error {
	if err := checkSpace(s.db.Path()); err != nil {
		return err
	}
	var dropped uint64
	err := s.db.Update(func(tx *bolt.Tx) error {
		data, active, q := tx.Bucket(meta), tx.Bucket(states), tx.Bucket(queue)
		if int64(value(data, epochKey)) != m.epoch {
			if err := tx.DeleteBucket(settled); err != nil {
				return err
			}
			if _, err := tx.CreateBucket(settled); err != nil {
				return err
			}
		}
		history := tx.Bucket(settled)
		receipts := tx.Bucket(delivery)
		encoded, err := json.Marshal(m.checkpoint)
		if err != nil {
			return err
		}
		if err = data.Put(checkpointKey, encoded); err != nil {
			return err
		}
		if err := data.Put(epochKey, number(uint64(m.epoch))); err != nil {
			return err
		}
		if !m.observedMinute.IsZero() {
			if err := data.Put(minuteKey, number(uint64(m.observedMinute.UnixMilli()))); err != nil {
				return err
			}
		}
		size, lost := value(data, sizeKey), value(data, dropKey)
		missed := make(map[string]counters)
		for _, event := range m.rows {
			id, _ := event["TrackerId"].(string)
			if d, ok := missed[id]; ok && event["EventID"] == "connection_closed" {
				event["Complete"], event["IncompleteReason"] = false, "queue_loss"
				up, _ := event["UnallocatedUpload"].(int64)
				down, _ := event["UnallocatedDownload"].(int64)
				event["UnallocatedUpload"], event["UnallocatedDownload"] = up+d.Up, down+d.Down
			}
			body, err := json.Marshal(event)
			if err != nil {
				return err
			}
			if len(body) > maxBatchBytes || size+uint64(len(body)) > s.limit {
				dropped++
				if event["EventID"] == "traffic_minute" {
					delta := counters{event["UploadDelta"].(int64), event["DownloadDelta"].(int64)}
					if st := m.active[id]; st != nil {
						st.Unallocated = st.Unallocated.plus(delta)
						st.Reason = "queue_loss"
					} else {
						missed[id] = missed[id].plus(delta)
					}
				}
				continue
			}
			seq, err := q.NextSequence()
			if err != nil {
				return err
			}
			if event["EventID"] == "connection_closed" && id != "" {
				// Keep one receipt until this close is acknowledged. Rejections
				// can arrive before or after the close is put on the queue.
				flags := byte(queuedClose)
				if v := receipts.Get([]byte(id)); len(v) > 0 {
					flags |= v[0]
				}
				if err := receipts.Put([]byte(id), []byte{flags}); err != nil {
					return err
				}
			}
			if err = q.Put(number(seq), body); err != nil {
				return err
			}
			size += uint64(len(body))
		}
		for id := range m.dirty {
			if old, ok := m.recent[id]; ok {
				entry := binary.BigEndian.AppendUint64(number(uint64(old.until)), uint64(old.createdAt))
				if err := history.Put([]byte(id), entry); err != nil {
					return err
				}
			} else if err := history.Delete([]byte(id)); err != nil {
				return err
			}
			if st := m.active[id]; st != nil {
				v, err := json.Marshal(st)
				if err != nil {
					return err
				}
				if err = active.Put([]byte(id), v); err != nil {
					return err
				}
			} else {
				if err := active.Delete([]byte(id)); err != nil {
					return err
				}
				// No queued close (lost tracker or quota exceeded).
				if v := receipts.Get([]byte(id)); len(v) > 0 && v[0]&queuedClose == 0 {
					if err := receipts.Delete([]byte(id)); err != nil {
						return err
					}
				}
			}
		}
		if err := data.Put(sizeKey, number(size)); err != nil {
			return err
		}
		return data.Put(dropKey, number(lost+dropped))
	})
	if err != nil {
		return err
	}
	if dropped > 0 {
		log.Printf("traffic queue capacity exceeded, lost %d events", dropped)
	}
	if len(m.rows) > 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	clear(m.dirty)
	m.rows = nil
	return nil
}

const (
	queuedClose    = 1
	rejectedMinute = 2
)

type batch struct {
	closes  []string
	rejects uint64
	keys    []uint64
	body    []byte
	drops   uint64
}

func (s *store) batch(limit int) (b batch, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		b.drops = value(tx.Bucket(meta), dropKey)
		b.rejects = value(tx.Bucket(meta), rejectKey)
		c := tx.Bucket(queue).Cursor()
		for k, v := c.First(); k != nil && len(b.keys) < limit; k, v = c.Next() {
			var id string
			if bytes.Contains(v, []byte(`"EventID":"connection_closed"`)) {
				var h struct{ TrackerId string }
				if err := json.Unmarshal(v, &h); err != nil {
					return err
				}
				id = h.TrackerId
				if flags := tx.Bucket(delivery).Get([]byte(id)); len(flags) > 0 && flags[0]&rejectedMinute != 0 {
					var fields map[string]json.RawMessage
					if err := json.Unmarshal(v, &fields); err != nil {
						return err
					}
					fields["Complete"] = json.RawMessage("false")
					fields["DeliveryLoss"] = json.RawMessage("true")
					if fields["IncompleteReason"] == nil {
						fields["IncompleteReason"] = json.RawMessage(`"seq_rejected"`)
					}
					body, err := json.Marshal(fields)
					if err != nil {
						return err
					}
					v = body
				}
			}
			if len(b.body) > 0 {
				if len(b.body)+1+len(v) > maxBatchBytes {
					break
				}
				b.body = append(b.body, '\n')
			}
			if id != "" {
				b.closes = append(b.closes, id)
			}
			b.body = append(b.body, v...)
			b.keys = append(b.keys, binary.BigEndian.Uint64(k))
		}
		return nil
	})
	return
}

func (s *store) ack(b batch, rejected bool) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		data, q := tx.Bucket(meta), tx.Bucket(queue)
		size := value(data, sizeKey)
		receipts := tx.Bucket(delivery)
		for _, id := range b.closes {
			if err := receipts.Delete([]byte(id)); err != nil {
				return err
			}
		}
		for _, id := range b.keys {
			k := number(id)
			body := q.Get(k)
			if rejected {
				var h struct{ EventID, TrackerId string }
				if err := json.Unmarshal(body, &h); err != nil {
					return err
				}
				if h.EventID == "traffic_minute" && h.TrackerId != "" {
					key := []byte(h.TrackerId)
					flags := byte(rejectedMinute)
					if v := receipts.Get(key); len(v) > 0 {
						flags |= v[0]
					}
					if flags&queuedClose != 0 || tx.Bucket(states).Get(key) != nil {
						if err := receipts.Put(key, []byte{flags}); err != nil {
							return err
						}
					}
				}
			}
			size -= uint64(len(body))
			if err := q.Delete(k); err != nil {
				return err
			}
		}
		if rejected {
			if err := data.Put(rejectKey, number(value(data, rejectKey)+uint64(len(b.keys)))); err != nil {
				return err
			}
		}
		return data.Put(sizeKey, number(size))
	})
}

var errIdle = errors.New("queue is empty")

func (s *store) send(ctx context.Context, client *http.Client, key string, limit int) error {
	b, err := s.batch(limit)
	if err != nil {
		return err
	}
	if len(b.keys) == 0 {
		reason, count, lossKey := "queue_loss", b.drops, dropKey
		if b.rejects > 0 {
			reason, count, lossKey = "seq_rejected", b.rejects, rejectKey
		}
		if count == 0 {
			return errIdle
		}
		body, _ := json.Marshal(row{"@t": stamp(time.Now()), "Source": "sing2seq", "Instance": s.instance, "@mt": "Traffic events lost: {Count}", "EventID": "collector_gap", "Reason": reason, "Count": count})
		if _, err = ingest.Post(ctx, client, s.url, key, body); err != nil {
			return err
		}
		return s.db.Update(func(tx *bolt.Tx) error {
			data := tx.Bucket(meta)
			return data.Put(lossKey, number(value(data, lossKey)-count))
		})
	}
	code, err := ingest.Post(ctx, client, s.url, key, b.body)
	if err == nil {
		return s.ack(b, false)
	}
	switch code {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		if len(b.keys) > 1 {
			return s.send(ctx, client, key, len(b.keys)/2)
		}
		log.Printf("invalid traffic event %d, Seq returned %d", b.keys[0], code)
		return s.ack(b, true)
	}
	return fmt.Errorf("Seq delivery: %w", err)
}

// Only one consumer may read and acknowledge a queue. Never hold a Bolt
// transaction over the HTTP request.
func (s *store) deliver(ctx context.Context, client *http.Client, key string) {
	backoff := time.Second
	for ctx.Err() == nil {
		err := s.send(ctx, client, key, 200)
		switch {
		case errors.Is(err, errIdle):
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			}
		case err != nil:
			if ctx.Err() != nil {
				return
			}
			log.Printf("traffic: %v, retry in %v", err, backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff + rand.N(backoff/4)):
			}
			backoff = min(time.Minute, backoff*2)
		default:
			backoff = time.Second
		}
	}
}

func (s *store) health(status row, now time.Time) error {
	return s.db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(meta)
		status["QueueBytes"] = value(data, sizeKey)
		status["UnreportedLosses"] = value(data, dropKey) + value(data, rejectKey)
		status["PendingRejections"] = value(data, rejectKey)
		var oldest struct {
			At time.Time `json:"@t"`
		}
		_, v := tx.Bucket(queue).Cursor().First()
		var age int64
		if v != nil && json.Unmarshal(v, &oldest) == nil && !oldest.At.IsZero() {
			age = max(0, int64(now.Sub(oldest.At).Seconds()))
		}
		status["OldestEventAgeSeconds"] = age
		return nil
	})
}
