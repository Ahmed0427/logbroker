package client

import (
	"context"
	"net"
	"testing"

	"github.com/ahmed0427/logbroker/internal/server"
	"github.com/ahmed0427/logbroker/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func newTestClient(t *testing.T) *Client {
	st, err := storage.NewLogStorage(t.TempDir(), 1024, 10)
	require.NoError(t, err)

	l := bufconn.Listen(1 << 20)
	gs := server.NewGRPCServer(st)
	go gs.Serve(l)

	c, err := New("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return l.DialContext(ctx)
		}),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		c.Close()
		gs.Stop()
		st.Close()
	})
	return c
}

func TestClientRoundTrip(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()

	require.NoError(t, c.CreateTopic(ctx, "orders", 2))

	topics, err := c.ListTopics(ctx)
	require.NoError(t, err)
	require.Len(t, topics, 1)
	assert.Equal(t, "orders", topics[0].Name)
	assert.ElementsMatch(t, []uint32{0, 1}, topics[0].Partitions)

	offsets, err := c.Produce(ctx, "orders", 1, AcksLeader,
		Record{Key: []byte("k"), Value: []byte("a")},
		Record{Value: []byte("b")},
	)
	require.NoError(t, err)
	assert.Equal(t, []uint64{0, 1}, offsets)

	earliest, latest, err := c.Offsets(ctx, "orders", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), earliest)
	assert.Equal(t, uint64(2), latest)

	var got []string
	for rec, err := range c.Consume(ctx, "orders", 1, ConsumeOptions{}) {
		require.NoError(t, err)
		assert.False(t, rec.Time.IsZero())
		got = append(got, string(rec.Value))
	}
	assert.Equal(t, []string{"a", "b"}, got)
}

func TestClientFollowBreak(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()

	_, err := c.Produce(ctx, "t", 0, AcksNone, Record{Value: []byte("v")})
	require.NoError(t, err)

	n := 0
	for _, err := range c.Consume(ctx, "t", 0, ConsumeOptions{Follow: true}) {
		require.NoError(t, err)
		n++
		break
	}
	assert.Equal(t, 1, n)
}

func TestClientErrors(t *testing.T) {
	c := newTestClient(t)

	var lastErr error
	for _, err := range c.Consume(context.Background(), "missing", 0, ConsumeOptions{}) {
		lastErr = err
	}
	assert.Equal(t, codes.NotFound, status.Code(lastErr))
}
