package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ahmed0427/logbroker/internal/server"
	"github.com/ahmed0427/logbroker/internal/storage"
)

func main() {
	port := flag.String("port", "50051", "port to listen on")
	baseDir := flag.String("dir", "", "storage base directory")
	segmentBytes := flag.Uint("segment-bytes", 10*1024*1024, "max bytes per segment file")
	maxSegments := flag.Uint("max-segments", 256, "segments kept per partition (min 1)")
	flag.Parse()

	if *baseDir == "" || *maxSegments == 0 {
		flag.Usage()
		os.Exit(1)
	}

	s, err := storage.NewLogStorage(*baseDir, uint32(*segmentBytes), uint32(*maxSegments))
	if err != nil {
		log.Fatalf("NewLogStorage: %v", err)
	}

	l, err := net.Listen("tcp", ":"+*port)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	srv := server.NewGRPCServer(s)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(l) }()
	log.Printf("broker listening on %s, data dir %s", l.Addr(), *baseDir)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case <-ctx.Done():
		log.Printf("shutting down")
	case err := <-serveErr:
		log.Printf("serve: %v", err)
	}

	// consume streams never finish by themselves, so GracefulStop needs a deadline.
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		log.Printf("graceful stop timed out, forcing")
		srv.Stop()
	}

	if err := s.Close(); err != nil {
		log.Printf("storage close: %v", err)
	}
	log.Printf("stopped")
}
