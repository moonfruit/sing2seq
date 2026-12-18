package traffic

import (
	"context"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

type daemon struct {
	api.UnimplementedStartedServiceServer
	t *testing.T
}

func (d daemon) GetVersion(ctx context.Context, _ *emptypb.Empty) (*api.Version, error) {
	if len(metadata.ValueFromIncomingContext(ctx, "authorization")) == 0 {
		d.t.Error("missing auth")
	}
	return &api.Version{ApiVersion: 7}, nil
}
func (d daemon) GetStartedAt(context.Context, *emptypb.Empty) (*api.StartedAt, error) {
	return &api.StartedAt{StartedAt: 123}, nil
}
func (d daemon) SubscribeConnections(r *api.SubscribeConnectionsRequest, stream grpc.ServerStreamingServer[api.ConnectionEvents]) error {
	auth := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
	if r.Interval != int64(2*time.Second) || len(auth) != 1 || auth[0] != "Bearer test" {
		d.t.Error("bad subscription")
	}
	if err := stream.Send(&api.ConnectionEvents{Reset_: true}); err != nil {
		return err
	}
	now := time.Now()
	return stream.Send(&api.ConnectionEvents{Events: []*api.ConnectionEvent{open("x", now, 20), update("x", 5), closeAt("x", now, 30)}})
}
func TestSubscriptionPersistsOnEOF(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	api.RegisterStartedServiceServer(server, daemon{t: t})
	go server.Serve(listener)
	defer server.Stop()
	s, err := openStore(filepath.Join(t.TempDir(), "queue.db"), "mac", "https://seq", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = s.session(ctx, Endpoint{"http://" + listener.Addr().String(), "test"}, Options{Interval: 2 * time.Second})
	b, err := s.batch(200)
	if err != nil || !strings.Contains(string(b.body), `"DownloadDelta":30`) {
		t.Fatal(err, string(b.body))
	}
}
