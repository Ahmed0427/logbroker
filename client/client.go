// Package client is a typed Go client for the LogBroker gRPC API.
package client

import (
	"context"
	"errors"
	"io"
	"iter"
	"time"

	pb "github.com/ahmed0427/logbroker/pb/logbroker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	conn *grpc.ClientConn
	rpc  pb.BrokerServiceClient
}

type Record struct {
	Offset uint64
	Time   time.Time
	Key    []byte
	Value  []byte
}

type Topic struct {
	Name       string
	Partitions []uint32
}

type Acks int

const (
	AcksNone Acks = iota
	AcksLeader
)

type ConsumeOptions struct {
	Offset uint64
	Limit  uint32
	Follow bool
}

// New connects lazily: the first RPC dials addr. Extra options are applied
// after the default plaintext credentials, so tests can pass a custom dialer.
func New(addr string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, rpc: pb.NewBrokerServiceClient(conn)}, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint32) error {
	_, err := c.rpc.CreateTopic(ctx, &pb.CreateTopicRequest{
		Name:          name,
		NumPartitions: partitions,
	})
	return err
}

func (c *Client) ListTopics(ctx context.Context) ([]Topic, error) {
	resp, err := c.rpc.ListTopics(ctx, &pb.ListTopicsRequest{})
	if err != nil {
		return nil, err
	}

	topics := make([]Topic, len(resp.Topics))
	for i, t := range resp.Topics {
		topics[i] = Topic{Name: t.Name, Partitions: t.Partitions}
	}
	return topics, nil
}

func (c *Client) Offsets(ctx context.Context, topic string, partition uint32) (earliest, latest uint64, err error) {
	resp, err := c.rpc.GetOffsets(ctx, &pb.GetOffsetsRequest{Topic: topic, Partition: partition})
	if err != nil {
		return 0, 0, err
	}
	return resp.Earliest, resp.Latest, nil
}

// Produce appends records and returns their offsets. Only Key and Value of
// each record are sent.
func (c *Client) Produce(ctx context.Context, topic string, partition uint32,
	acks Acks, records ...Record) ([]uint64, error) {

	req := &pb.ProduceRequest{
		Topic:     topic,
		Partition: partition,
		Records:   make([]*pb.Record, len(records)),
	}
	if acks == AcksLeader {
		req.Acks = pb.Acks_ACKS_LEADER
	}
	for i, r := range records {
		req.Records[i] = &pb.Record{Key: r.Key, Value: r.Value}
	}

	resp, err := c.rpc.Produce(ctx, req)
	if err != nil {
		return nil, err
	}
	return resp.Offsets, nil
}

// Consume streams records starting at opts.Offset. Breaking out of the range
// loop cancels the stream on the server.
func (c *Client) Consume(ctx context.Context, topic string, partition uint32,
	opts ConsumeOptions) iter.Seq2[Record, error] {

	return func(yield func(Record, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		stream, err := c.rpc.Consume(ctx, &pb.ConsumeRequest{
			Topic:     topic,
			Partition: partition,
			Offset:    opts.Offset,
			Limit:     opts.Limit,
			Follow:    opts.Follow,
		})
		if err != nil {
			yield(Record{}, err)
			return
		}

		for {
			msg, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(Record{}, err)
				return
			}

			rec := Record{
				Offset: msg.Offset,
				Time:   msg.Timestamp.AsTime(),
				Key:    msg.Key,
				Value:  msg.Value,
			}
			if !yield(rec, nil) {
				return
			}
		}
	}
}
