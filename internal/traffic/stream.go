package traffic

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	windowBytes      = 4 << 20
	maxFrameBytes    = 32 << 20
	receiveBudget    = 8 << 20
	receiveBlock     = 64 << 10
	maxFrames        = receiveBudget / receiveBlock
	heartbeat        = 5 * time.Second
	snapshotCooldown = 15 * time.Second
	snapshotTimeout  = 8 * time.Second
	// Allow for a full cooldown, one RPC and scheduling the next flush.
	closeWait = snapshotCooldown + snapshotTimeout + 2*time.Second
)

func newClient(host string, cred credentials.TransportCredentials) (*grpc.ClientConn, error) {
	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		// Some kernels clamp or reject the hint. Keep the working socket.
		if tcp, ok := conn.(*net.TCPConn); ok {
			if err := tcp.SetReadBuffer(2 << 20); err != nil {
				log.Printf("traffic: using default TCP receive buffer: %v", err)
			}
		}
		return conn, nil
	}
	return grpc.NewClient("passthrough:///"+host,
		grpc.WithTransportCredentials(cred), grpc.WithContextDialer(dial),
		grpc.WithStaticStreamWindowSize(windowBytes), grpc.WithStaticConnWindowSize(windowBytes),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxFrameBytes)))
}

type response struct {
	events *api.ConnectionEvents
	err    error
	at     time.Time
	blocks int
}

// One reader and one ordered consumer. A large reset may occupy the entire
// budget. Backpressure, rather than discard, when the disk is slow.
type inbox struct {
	incoming chan response
	used     chan struct{}
}

func newInbox() *inbox { return &inbox{make(chan response, maxFrames), make(chan struct{}, maxFrames)} }
func (q *inbox) send(ctx context.Context, r response) bool {
	size := proto.Size(r.events) + len(r.events.GetEvents())*384
	r.blocks = min(maxFrames, max(1, (size+receiveBlock-1)/receiveBlock))
	for range r.blocks {
		select {
		case q.used <- struct{}{}:
		case <-ctx.Done():
			return false
		}
	}
	select {
	case q.incoming <- r:
		return true
	case <-ctx.Done():
		return false
	}
}
func (q *inbox) release(r response) {
	for range r.blocks {
		<-q.used
	}
}
func (q *inbox) receive(ctx context.Context, stream grpc.ServerStreamingClient[api.ConnectionEvents]) {
	for {
		events, err := stream.Recv()
		if !q.send(ctx, response{events: events, err: err, at: time.Now().UTC()}) || err != nil {
			return
		}
	}
}

// Take one independent snapshot. A service replacement makes every tracker
// from the old session ineligible for repair.
func snapshot(ctx context.Context, client api.StartedServiceClient, epoch int64) (*api.ConnectionEvents, error) {
	ctx, cancel := context.WithTimeout(ctx, snapshotTimeout)
	defer cancel()
	stream, err := client.SubscribeConnections(ctx, &api.SubscribeConnectionsRequest{Interval: int64(time.Minute)})
	if err != nil {
		return nil, err
	}
	batch, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	if !batch.GetReset_() {
		return nil, errors.New("missing repair snapshot")
	}
	current, err := client.GetStartedAt(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}
	if current.GetStartedAt() != epoch {
		return nil, errServiceChanged
	}
	return batch, nil
}

var errServiceChanged = errors.New("sing-box service changed during recovery")

type statusSample struct {
	at    time.Time
	value *api.Status
	err   error
	fatal bool
}

func statusStream(ctx context.Context, client api.StartedServiceClient, epoch int64, interval time.Duration, out chan<- statusSample) {
	// Heartbeats and accounting remain active even without raw status rows.
	if interval <= 0 || interval > heartbeat {
		interval = heartbeat
	}
	backoff := time.Second
	for ctx.Err() == nil {
		child, cancel := context.WithCancel(ctx)
		timeout := time.AfterFunc(3*interval+3*time.Second, cancel)
		stream, err := client.SubscribeStatus(child, &api.SubscribeStatusRequest{Interval: int64(interval)})
		for err == nil {
			var v *api.Status
			v, err = stream.Recv()
			if err != nil {
				break
			}
			timeout.Reset(3*interval + 3*time.Second)
			backoff = time.Second
			select {
			case out <- statusSample{at: time.Now().UTC(), value: v}:
			case <-ctx.Done():
				timeout.Stop()
				cancel()
				return
			}
		}
		timeout.Stop()
		cancel()
		if ctx.Err() != nil {
			return
		}
		// An isolated status failure must not restart a healthy main stream.
		// Probe the service on the same connection to detect a half-open link.
		probe, stop := context.WithTimeout(ctx, 3*time.Second)
		current, probeErr := client.GetStartedAt(probe, &emptypb.Empty{})
		stop()
		failure := statusSample{at: time.Now().UTC(), err: err}
		if probeErr != nil {
			failure.err, failure.fatal = fmt.Errorf("heartbeat: %w", probeErr), true
		} else if current.GetStartedAt() != epoch {
			failure.err, failure.fatal = errServiceChanged, true
		}
		select {
		case out <- failure:
		case <-ctx.Done():
			return
		}
		if failure.fatal {
			return
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(30*time.Second, backoff*2)
	}
}

func statusRow(instance string, s, prev statusSample) row {
	v := s.value
	r := row{"@t": stamp(s.at), "@mt": "Traffic status {ConnectionsIn} connections", "Source": "sing-box-status", "Instance": instance, "EventID": "traffic_status", "Memory": v.Memory, "Goroutines": v.Goroutines, "ConnectionsIn": v.ConnectionsIn, "ConnectionsOut": v.ConnectionsOut, "UploadTotal": v.UplinkTotal, "DownloadTotal": v.DownlinkTotal, "TrafficAvailable": v.TrafficAvailable}
	if p := prev.value; p != nil && p.TrafficAvailable && v.TrafficAvailable && s.at.After(prev.at) && v.UplinkTotal >= p.UplinkTotal && v.DownlinkTotal >= p.DownlinkTotal {
		seconds := s.at.Sub(prev.at).Seconds()
		r["UploadBytesPerSecond"] = float64(v.UplinkTotal-p.UplinkTotal) / seconds
		r["DownloadBytesPerSecond"] = float64(v.DownlinkTotal-p.DownlinkTotal) / seconds
	}
	return r
}
