package traffic

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestInboxBackpressure(t *testing.T) {
	q := newInbox()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	large := &api.ConnectionEvents{Events: []*api.ConnectionEvent{open("a", start, 0)}}
	large.Events[0].Connection.Domain = strings.Repeat("x", receiveBudget)
	if !q.send(ctx, response{events: large}) || len(q.used) != maxFrames {
		t.Fatal("oversize frame bypassed budget")
	}
	done := make(chan bool, 1)
	go func() { done <- q.send(ctx, response{}) }()
	select {
	case <-done:
		t.Fatal("unbounded receive")
	case <-time.After(10 * time.Millisecond):
	}
	q.release(<-q.incoming)
	if !<-done {
		t.Fatal("lost frame")
	}
	q.release(<-q.incoming)
	for range maxFrames {
		q.send(ctx, response{})
	}
	cancel()
	if q.send(ctx, response{}) {
		t.Fatal("blocked receiver did not exit")
	}
}

type repairDaemon struct {
	daemon
	streams, statusStreams atomic.Int32
}

func (d *repairDaemon) SubscribeConnections(_ *api.SubscribeConnectionsRequest, stream grpc.ServerStreamingServer[api.ConnectionEvents]) error {
	switch d.streams.Add(1) {
	case 1:
		if err := stream.Send(&api.ConnectionEvents{Reset_: true}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	case 2:
		now := time.Now().Add(-time.Millisecond)
		if err := stream.Send(&api.ConnectionEvents{Reset_: true, Events: []*api.ConnectionEvent{history("missed", now, now, 30)}}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	default:
		return status.Error(codes.Internal, "unexpected resubscription")
	}
}
func (d *repairDaemon) SubscribeStatus(_ *api.SubscribeStatusRequest, stream grpc.ServerStreamingServer[api.Status]) error {
	if d.statusStreams.Add(1) == 1 {
		return status.Error(codes.Unavailable, "transient status failure")
	}
	if err := stream.Send(&api.Status{TrafficAvailable: true}); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(200 * time.Millisecond):
		}
		if err := stream.Send(&api.Status{TrafficAvailable: true, DownlinkTotal: 30}); err != nil {
			return err
		}
	}
}

type stalledDaemon struct {
	daemon
	stalled atomic.Bool
}

func (d *stalledDaemon) SubscribeStatus(_ *api.SubscribeStatusRequest, s grpc.ServerStreamingServer[api.Status]) error {
	d.stalled.Store(true)
	<-s.Context().Done()
	return s.Context().Err()
}
func (d *stalledDaemon) SubscribeConnections(_ *api.SubscribeConnectionsRequest, s grpc.ServerStreamingServer[api.ConnectionEvents]) error {
	if err := s.Send(&api.ConnectionEvents{Reset_: true}); err != nil {
		return err
	}
	<-s.Context().Done()
	return s.Context().Err()
}
func (d *stalledDaemon) GetStartedAt(ctx context.Context, r *emptypb.Empty) (*api.StartedAt, error) {
	if d.stalled.Load() {
		return nil, status.Error(codes.Unavailable, "stalled transport")
	}
	return d.daemon.GetStartedAt(ctx, r)
}
func TestStalledHeartbeatEndsSession(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	api.RegisterStartedServiceServer(server, &stalledDaemon{daemon: daemon{t: t}})
	go server.Serve(listener)
	defer server.Stop()
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	err = s.session(ctx, Endpoint{"http://" + listener.Addr().String(), "test"}, Options{StatusInterval: 50 * time.Millisecond, Interval: 2 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "heartbeat") || ctx.Err() != nil {
		t.Fatal("stalled stream was not detected", err)
	}
}

func TestLiveSnapshotAfterStatusReconnect(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	d := &repairDaemon{daemon: daemon{t: t}}
	api.RegisterStartedServiceServer(server, d)
	go server.Serve(listener)
	defer server.Stop()
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- s.session(ctx, Endpoint{"http://" + listener.Addr().String(), "test"}, Options{Interval: time.Millisecond * 100})
	}()
	defer func() { cancel(); <-done }()
	for {
		b, err := s.batch(100)
		if err != nil {
			t.Fatal(err)
		}
		body := string(b.body)
		if strings.Contains(body, `"Recovered":true`) {
			if d.streams.Load() != 2 || d.statusStreams.Load() != 2 || strings.Count(body, `"EventID":"collector_started"`) != 1 || !strings.Contains(body, `"DownloadDelta":30`) || !strings.Contains(body, "status_interrupted") || strings.Contains(body, "traffic_status") {
				t.Fatal(body)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("no automatic repair", body)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
