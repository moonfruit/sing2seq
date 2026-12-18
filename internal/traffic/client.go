package traffic

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

type Endpoint struct{ URL, Secret string }
type Options struct {
	Discover                        func() (Endpoint, error)
	Stopping                        func() bool
	Instance, Database, SeqURL, Key string
	Insecure, Details               bool
	Interval, StatusInterval        time.Duration
	MaxActive                       int
	QueueBytes                      uint64
}

func (o Options) stopping() bool { return o.Stopping != nil && o.Stopping() }

func parseURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("expected http(s) URL without credentials, query or fragment")
	}
	return u, nil
}
func (e Endpoint) address() (*url.URL, error) {
	u, err := parseURL(e.URL)
	if err != nil || strings.Trim(u.Path, "/") != "" {
		return nil, errors.New("invalid sing-box API URL")
	}
	if u.Port() == "" {
		port := "443"
		if u.Scheme == "http" {
			port = "80"
		}
		u.Host = net.JoinHostPort(u.Hostname(), port)
	}
	return u, nil
}

// Run owns the state database. Only the subscription is replaced on reload;
// the queue keeps draining even if the daemon is offline.
func Run(ctx context.Context, o Options, reload <-chan struct{}) error {
	if o.Interval <= 0 || o.Interval > time.Minute || o.StatusInterval < 0 || o.MaxActive < 1 || o.MaxActive > maxActive || o.QueueBytes == 0 || o.Instance == "" {
		return errors.New("invalid traffic collection limits or instance")
	}
	if _, err := parseURL(o.SeqURL); err != nil {
		return fmt.Errorf("Seq: %w", err)
	}
	ep, err := o.Discover()
	if err != nil {
		return err
	}
	if _, err = ep.address(); err != nil {
		return err
	}
	s, err := openStore(o.Database, o.Instance, o.SeqURL, o.QueueBytes)
	if err != nil {
		return err
	}
	defer s.db.Close()
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: o.Insecure}}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	delivery, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.deliver(delivery, client, o.Key) }()
	defer func() {
		// Bound shutdown, retaining unacknowledged events on disk.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			b, err := s.batch(1)
			if err != nil || len(b.keys) == 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		stop()
		<-done
	}()
	backoff := time.Second
	for ctx.Err() == nil && !o.stopping() {
		start := time.Now()
		session, cancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func(ep Endpoint) { result <- s.session(session, ep, o) }(ep)
		select {
		case <-ctx.Done():
			cancel()
			<-result
			return nil
		case <-reload:
			cancel()
			<-result
		case err := <-result:
			cancel()
			if ctx.Err() != nil || o.stopping() {
				return nil
			}
			if time.Since(start) > time.Minute {
				backoff = time.Second
			}
			log.Printf("traffic stream interrupted: %v, retry in %s", err, backoff)
			select {
			case <-ctx.Done():
				return nil
			case <-reload:
			case <-time.After(backoff + rand.N(backoff/4)):
				backoff = min(30*time.Second, backoff*2)
			}
		}
		candidate, err := o.Discover()
		if err == nil {
			_, err = candidate.address()
		}
		if err == nil {
			ep = candidate
		} else {
			log.Printf("traffic configuration unchanged: %v", err)
		}
	}
	return nil
}

// Consume explicit requests only at dispatch. A close that arrived during
// another snapshot stays eligible until its total arrives or its wait expires.
func (m *meter) startSnapshot(now time.Time) bool {
	if (!m.needSnapshot && len(m.closing) == 0) || m.snapshotPending || now.Sub(m.lastSnapshot) < snapshotCooldown {
		return false
	}
	m.snapshotPending, m.needSnapshot = true, false
	m.lastSnapshot = now
	return true
}

func (s *store) session(parent context.Context, ep Endpoint, o Options) error {
	u, err := ep.address()
	if err != nil {
		return err
	}
	var cred credentials.TransportCredentials = insecure.NewCredentials()
	if u.Scheme == "https" {
		cred = credentials.NewTLS(&tls.Config{ServerName: u.Hostname()})
	}
	conn, err := newClient(u.Host, cred)
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	if ep.Secret != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+ep.Secret)
	}
	client := api.NewStartedServiceClient(conn)
	initCtx, end := context.WithTimeout(ctx, 8*time.Second)
	defer end()
	version, err := client.GetVersion(initCtx, &emptypb.Empty{})
	if err != nil {
		return fmt.Errorf("GetVersion: %w", err)
	}
	end()
	requestedAt := time.Now().UTC()
	stream, err := client.SubscribeConnections(ctx, &api.SubscribeConnectionsRequest{Interval: int64(o.Interval)})
	if err != nil {
		return err
	}
	m, err := s.load()
	if err != nil {
		return err
	}
	m.requestedAt = requestedAt
	m.details = o.Details
	if o.MaxActive > 0 {
		m.limit = o.MaxActive
	}
	in := newInbox()
	go in.receive(ctx, stream)
	statuses := make(chan statusSample, 1)
	repairs := make(chan response, 1)
	flush := time.NewTicker(250 * time.Millisecond)
	defer flush.Stop()
	initial := time.NewTimer(15 * time.Second)
	defer initial.Stop()
	ready, statusDown, checkpointDue := false, false, false
	var countersUnavailable bool
	var lastMinute time.Time
	var previous statusSample
	health := func(r row) error {
		r["TrackedConnections"] = len(m.active)
		r["BufferedFrames"] = len(in.incoming)
		r["ServiceStartedAt"] = m.epoch
		return s.health(r, time.Now())
	}
	for {
		var exit error
		persist := false
		select {
		case <-ctx.Done():
			exit = ctx.Err()
		case <-initial.C:
			return errors.New("missing initial connection snapshot")
		case sample := <-statuses:
			if sample.err != nil {
				if sample.fatal {
					exit = sample.err
					break
				}
				if !statusDown {
					log.Printf("traffic status interrupted: %v", sample.err)
					m.gap(sample.at, "status_interrupted", 1)
				}
				statusDown = true
				previous = statusSample{}
				break
			}
			statusDown = false
			now, v := sample.at, sample.value
			if now.After(m.checkpoint.LastContact) {
				m.checkpoint.LastContact = now
			}
			if !v.TrafficAvailable || v.UplinkTotal < 0 || v.DownlinkTotal < 0 {
				if !countersUnavailable {
					m.gap(now, "traffic_counters_unavailable", 1)
					countersUnavailable = true
				}
			} else {
				countersUnavailable = false
				before := len(m.rows)
				if m.sample(now, v.UplinkTotal+v.DownlinkTotal, o.Interval) && !m.snapshotPending {
					m.needSnapshot = true
				}
				if len(m.rows) > before {
					if err := health(m.rows[len(m.rows)-1]); err != nil {
						return err
					}
				}
				checkpointDue = true
			}
			if o.StatusInterval > 0 && (previous.value == nil || now.Sub(previous.at) >= o.StatusInterval-o.StatusInterval/20) {
				r := statusRow(s.instance, sample, previous)
				if err := health(r); err != nil {
					return err
				}
				m.rows = append(m.rows, r)
				previous = sample
			}
		case repair := <-repairs:
			m.snapshotPending = false
			if errors.Is(repair.err, errServiceChanged) {
				exit = repair.err
				break
			}
			if repair.err != nil {
				log.Printf("traffic snapshot: %v", repair.err)
				m.gap(repair.at, "snapshot_failed", 1)
			} else {
				m.recoverHistory(repair.at, repair.events.Events)
			}
			persist = true
		case <-flush.C:
			now := time.Now().UTC()
			if ready {
				m.expireCloses(now)
				if minute := now.Truncate(time.Minute); !minute.Equal(lastMinute) {
					m.tick(now)
					checkpointDue = checkpointDue || len(m.active) > 0
					lastMinute = minute
				}
				if m.startSnapshot(now) {
					go func(epoch int64) {
						events, err := snapshot(ctx, client, epoch)
						repairs <- response{at: time.Now().UTC(), events: events, err: err}
					}(m.epoch)
				}
			}
			persist = true
		case r := <-in.incoming:
			in.release(r)
			if r.err != nil {
				exit = r.err
				break
			}
			now := r.at
			if r.events.Reset_ {
				initial.Stop()
				epochCtx, stop := context.WithTimeout(ctx, 8*time.Second)
				epoch, err := client.GetStartedAt(epochCtx, &emptypb.Empty{})
				stop()
				if err != nil {
					return fmt.Errorf("GetStartedAt: %w", err)
				}
				if epoch.GetStartedAt() <= 0 {
					return errors.New("invalid sing-box start time")
				}
				if ready && m.epoch != epoch.StartedAt {
					exit = errServiceChanged
					break
				}
				m.reset(now, epoch.StartedAt, r.events.Events)
				m.rows = append(m.rows, row{"@t": stamp(now), "@mt": "Traffic subscription started ({Active} active)", "Source": "sing2seq", "EventID": "collector_started", "Instance": s.instance, "Active": len(m.active), "APIVersion": version.ApiVersion, "ServiceStartedAt": epoch.StartedAt})
				if !ready {
					go statusStream(ctx, client, m.epoch, o.StatusInterval, statuses)
				}
				ready, persist = true, true
				lastMinute = now.Truncate(time.Minute)
			} else {
				if !ready {
					return errors.New("expected initial connection snapshot")
				}
				for _, e := range r.events.Events {
					m.apply(now, e)
					if len(m.rows) >= 200 || len(m.dirty) >= 4096 {
						if err = s.save(m); err != nil {
							return err
						}
					}
				}
			}
			if now.After(m.checkpoint.LastContact) {
				m.checkpoint.LastContact = now
			}
		}
		if exit != nil && ready && parent.Err() == nil && !o.stopping() {
			m.gap(time.Now(), "subscription_interrupted", 1)
		}
		if (persist || exit != nil) && (checkpointDue || len(m.dirty) > 0 || len(m.rows) > 0) {
			if err = s.save(m); err != nil {
				return fmt.Errorf("checkpoint: %w", err)
			}
			checkpointDue = false
		}
		if exit != nil {
			return exit
		}
	}
}
