package server

import (
	"context"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ahmed0427/logbroker/internal/storage"
	pb "github.com/ahmed0427/logbroker/pb/logbroker/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

func setupTestServer(t *testing.T) (pb.BrokerServiceClient, func()) {
	tmpDir, err := os.MkdirTemp("", "broker-test-*")
	require.NoError(t, err)

	storage, err := storage.NewLogStorage(tmpDir, 1024, 10)
	if err != nil {
		t.Fatalf("NewLogStorage: %v", err)
	}

	l := bufconn.Listen(bufSize)
	s := grpc.NewServer()
	pb.RegisterBrokerServiceServer(s, NewBrokerServer(storage))

	go func() {
		if err := s.Serve(l); err != nil {
			t.Logf("Server exited with error: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return l.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	client := pb.NewBrokerServiceClient(conn)

	cleanup := func() {
		conn.Close()
		s.Stop()
		os.RemoveAll(tmpDir)
	}

	return client, cleanup
}

func TestBrokerServerProduceAndConsume(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx := context.Background()

	produceResp, err := client.Produce(ctx, &pb.ProduceRequest{
		Topic:     "test-topic",
		Partition: 0,
		Records: []*pb.Record{
			{Key: []byte("key1"), Value: []byte("value1")},
			{Key: []byte("key2"), Value: []byte("value2")},
		},
		Acks: pb.Acks_ACKS_LEADER,
	})
	require.NoError(t, err)
	assert.Len(t, produceResp.Offsets, 2)
	assert.Equal(t, uint64(0), produceResp.Offsets[0])
	assert.Equal(t, uint64(1), produceResp.Offsets[1])

	consumeClient, err := client.Consume(ctx, &pb.ConsumeRequest{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    0,
	})
	require.NoError(t, err)

	msg, err := consumeClient.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(0), msg.Offset)
	assert.Equal(t, []byte("key1"), msg.Key)
	assert.Equal(t, []byte("value1"), msg.Value)

	msg, err = consumeClient.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(1), msg.Offset)
	assert.Equal(t, []byte("key2"), msg.Key)
	assert.Equal(t, []byte("value2"), msg.Value)
	_, err = consumeClient.Recv()
	assert.ErrorIs(t, err, io.EOF)

	ctxTimeout, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	consumeClient, err = client.Consume(ctxTimeout, &pb.ConsumeRequest{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    2,
		Follow:    true,
	})
	require.NoError(t, err)

	_, err = consumeClient.Recv()
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func TestBrokerServerFollowIsPushed(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: "t"})
	require.NoError(t, err)

	stream, err := client.Consume(ctx, &pb.ConsumeRequest{Topic: "t", Follow: true})
	require.NoError(t, err)

	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	_, err = client.Produce(ctx, &pb.ProduceRequest{
		Topic:   "t",
		Records: []*pb.Record{{Value: []byte("v")}},
	})
	require.NoError(t, err)

	_, err = stream.Recv()
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 20*time.Millisecond)
}

func TestBrokerServerTopicManagement(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx := context.Background()

	_, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{
		Name:          "new-topic",
		NumPartitions: 3,
	})
	require.NoError(t, err)

	// produce to each partition
	for i := uint32(0); i < 3; i++ {
		produceResp, err := client.Produce(ctx, &pb.ProduceRequest{
			Topic:     "new-topic",
			Partition: i,
			Records: []*pb.Record{
				{Key: []byte("key"), Value: []byte("value")},
			},
		})
		require.NoError(t, err)
		assert.Len(t, produceResp.Offsets, 1)
	}

	listResp, err := client.ListTopics(ctx, &pb.ListTopicsRequest{})
	require.NoError(t, err)
	var found bool
	for _, topic := range listResp.Topics {
		if topic.Name == "new-topic" {
			assert.ElementsMatch(t, topic.Partitions, []uint32{0, 1, 2})
			found = true
		}
	}
	require.True(t, found, "new-topic should be listed")
}

func TestHighConcurrency(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx := context.Background()
	topic := "concurrency-test"
	numProducers := 10
	numMessages := 100

	var wg sync.WaitGroup
	errCh := make(chan error, numProducers*numMessages)

	for i := 0; i < numProducers; i++ {
		wg.Add(1)

		go func(producerID int) {
			defer wg.Done()

			for j := 0; j < numMessages; j++ {
				_, err := client.Produce(ctx, &pb.ProduceRequest{
					Topic:     topic,
					Partition: uint32(producerID % 5),
					Records: []*pb.Record{
						{
							Key:   []byte("key"),
							Value: []byte("value"),
						},
					},
				})
				if err != nil {
					errCh <- err
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}

	// Verify all messages are consumable
	for p := 0; p < 5; p++ {
		ctxTimeout, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		stream, err := client.Consume(ctxTimeout, &pb.ConsumeRequest{
			Topic:     topic,
			Partition: uint32(p),
			Offset:    0,
		})
		require.NoError(t, err)

		count := 0
		for {
			_, err := stream.Recv()
			if err != nil {
				break
			}
			count++
		}

		require.Equal(t, numMessages*numProducers/5, count)
		cancel()
	}
}

func TestBrokerServerConsumeLimit(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx := context.Background()

	records := make([]*pb.Record, 5)
	for i := range records {
		records[i] = &pb.Record{Value: []byte("v")}
	}
	_, err := client.Produce(ctx, &pb.ProduceRequest{Topic: "t", Records: records})
	require.NoError(t, err)

	stream, err := client.Consume(ctx, &pb.ConsumeRequest{Topic: "t", Offset: 1, Limit: 3})
	require.NoError(t, err)

	for want := uint64(1); want <= 3; want++ {
		msg, err := stream.Recv()
		require.NoError(t, err)
		assert.Equal(t, want, msg.Offset)
	}
	_, err = stream.Recv()
	assert.ErrorIs(t, err, io.EOF)
}

func TestBrokerServerConsumeNotFound(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	stream, err := client.Consume(context.Background(), &pb.ConsumeRequest{Topic: "nope"})
	require.NoError(t, err)

	_, err = stream.Recv()
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestBrokerServerProduceTooLarge(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	_, err := client.Produce(context.Background(), &pb.ProduceRequest{
		Topic:   "t",
		Records: []*pb.Record{{Value: make([]byte, 2048)}},
	})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestBrokerServerGetOffsets(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()

	ctx := context.Background()

	_, err := client.GetOffsets(ctx, &pb.GetOffsetsRequest{Topic: "t"})
	assert.Equal(t, codes.NotFound, status.Code(err))

	_, err = client.Produce(ctx, &pb.ProduceRequest{
		Topic:   "t",
		Records: []*pb.Record{{Value: []byte("a")}, {Value: []byte("b")}},
	})
	require.NoError(t, err)

	resp, err := client.GetOffsets(ctx, &pb.GetOffsetsRequest{Topic: "t"})
	require.NoError(t, err)
	assert.Equal(t, uint64(0), resp.Earliest)
	assert.Equal(t, uint64(2), resp.Latest)
}

func TestBrokerServerInvalidTopic(t *testing.T) {
	client, cleanup := setupTestServer(t)
	defer cleanup()
	ctr := pb.CreateTopicRequest{Name: "../escape"}
	_, err := client.CreateTopic(context.Background(), &ctr)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
