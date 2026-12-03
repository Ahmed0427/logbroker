package server

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/ahmed0427/logbroker/internal/storage"
	pb "github.com/ahmed0427/logbroker/pb/logbroker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	grpc_health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const consumeBatch = 100

type BrokerServer struct {
	storage *storage.LogStorage
	pb.UnimplementedBrokerServiceServer
}

func NewBrokerServer(s *storage.LogStorage) *BrokerServer {
	return &BrokerServer{storage: s}
}

func (s *BrokerServer) Produce(ctx context.Context,
	req *pb.ProduceRequest) (*pb.ProduceResponse, error) {

	offsets := make([]uint64, 0, len(req.Records))

	for _, r := range req.Records {
		offset, err := s.storage.Produce(req.Topic, req.Partition, r.Key, r.Value)
		if err != nil {
			return nil, storageError(err)
		}
		offsets = append(offsets, offset)
	}

	if req.Acks == pb.Acks_ACKS_LEADER {
		partition, err := s.storage.GetPartition(req.Topic, req.Partition)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to get partition: %s", err.Error())
		}
		if err := partition.Flush(); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to flush: %s", err.Error())
		}
	}

	return &pb.ProduceResponse{Offsets: offsets}, nil
}

func storageError(err error) error {
	switch {
	case errors.Is(err, storage.ErrInvalidTopic), errors.Is(err, storage.ErrRecordTooLarge):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, storage.ErrPartitionNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, storage.ErrOffsetOutOfRange):
		return status.Error(codes.OutOfRange, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func (s *BrokerServer) Consume(
	req *pb.ConsumeRequest,
	stream grpc.ServerStreamingServer[pb.ConsumeResponse],
) error {

	offset := req.Offset
	var sent uint32

	for req.Limit == 0 || sent < req.Limit {
		n := consumeBatch
		if req.Limit > 0 {
			n = min(n, int(req.Limit-sent))
		}

		entries, err := s.storage.Consume(req.Topic, req.Partition, offset, n)
		if err != nil {
			return storageError(err)
		}

		if len(entries) == 0 {
			if !req.Follow {
				return nil
			}
			wait, err := s.storage.Wait(req.Topic, req.Partition, offset)
			if err != nil {
				return storageError(err)
			}
			select {
			case <-stream.Context().Done():
				return status.FromContextError(stream.Context().Err()).Err()
			case <-wait:
				continue
			}
		}

		for _, e := range entries {
			if err := stream.Send(&pb.ConsumeResponse{
				Offset:    e.Offset,
				Timestamp: timestamppb.New(time.Unix(0, int64(e.Timestamp))),
				Key:       e.Key,
				Value:     e.Value,
			}); err != nil {
				return err
			}
		}
		offset = entries[len(entries)-1].Offset + 1
		sent += uint32(len(entries))
	}

	return nil
}

func (s *BrokerServer) CreateTopic(ctx context.Context,
	req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {

	if req.NumPartitions == 0 {
		req.NumPartitions = 1 // default to 1 partition
	}

	// initialize all partitions for the topic
	for i := uint32(0); i < req.NumPartitions; i++ {
		_, err := s.storage.GetPartition(req.Name, i)
		if err != nil {
			return nil, storageError(err)
		}
	}

	return &pb.CreateTopicResponse{}, nil
}

func (s *BrokerServer) ListTopics(ctx context.Context,
	req *pb.ListTopicsRequest) (*pb.ListTopicsResponse, error) {

	topicMetadata := s.storage.StorageMetadata()

	topics := make([]*pb.TopicMetadata, len(topicMetadata))

	for i, tm := range topicMetadata {
		topics[i] = &pb.TopicMetadata{
			Name:       tm.Name,
			Partitions: tm.Partitions,
		}
	}

	return &pb.ListTopicsResponse{Topics: topics}, nil
}

func (s *BrokerServer) GetOffsets(ctx context.Context,
	req *pb.GetOffsetsRequest) (*pb.GetOffsetsResponse, error) {

	earliest, latest, err := s.storage.Offsets(req.Topic, req.Partition)
	if err != nil {
		return nil, storageError(err)
	}

	return &pb.GetOffsetsResponse{Earliest: earliest, Latest: latest}, nil
}

func NewGRPCServer(s *storage.LogStorage) *grpc.Server {
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(unaryErrorInterceptor),
		grpc.StreamInterceptor(streamErrorInterceptor),
	)
	pb.RegisterBrokerServiceServer(srv, NewBrokerServer(s))
	grpc_health.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	return srv
}

// Error interceptors for consistent error handling
func unaryErrorInterceptor(ctx context.Context, req interface{},
	info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {

	resp, err := handler(ctx, req)
	if err != nil {
		log.Printf("Unary call %s failed: %v", info.FullMethod, err)
		return nil, err
	}
	return resp, nil
}

func streamErrorInterceptor(srv interface{}, stream grpc.ServerStream,
	info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {

	err := handler(srv, stream)
	if err != nil {
		log.Printf("Stream call %s failed: %v", info.FullMethod, err)
		return err
	}
	return nil
}
