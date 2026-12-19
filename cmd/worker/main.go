package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	var (
		id          = flag.Uint("id", 1, "worker ID")
		listen      = flag.String("listen", "127.0.0.1:0", "worker gRPC address")
		routerAddr  = flag.String("router", "127.0.0.1:50051", "router gRPC address")
		epochFile   = flag.String("epoch-file", "", "persistent epoch file path")
		capacity    = flag.Int("capacity", 8192, "cache block capacity")
		blockSize   = flag.Int("block-size", 32, "tokens per cache block")
		maxOut      = flag.Int("max-outstanding", 16, "max concurrent executes")
		prefill     = flag.Duration("prefill-per-token", time.Microsecond, "simulated prefill per token")
		decode      = flag.Duration("decode-per-token", time.Millisecond, "simulated decode per output token")
		timeScale   = flag.Float64("time-scale", 1, "multiplier on simulated delays")
	)
	flag.Parse()
	if *epochFile == "" {
		log.Fatal("epoch-file is required")
	}

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}

	cfg := worker.DefaultConfig()
	cfg.ID = uint32(*id)
	cfg.Address = listener.Addr().String()
	cfg.EpochFile = *epochFile
	cfg.Capacity = *capacity
	cfg.BlockSize = *blockSize
	cfg.MaxOutstanding = *maxOut

	sim := gpu.New(gpu.Config{
		BlockSize:       cfg.BlockSize,
		PrefillPerToken: *prefill,
		DecodePerToken:  *decode,
		TimeScale:       *timeScale,
	})
	impl, err := worker.MakeWorkerServer(cfg, sim.Executor())
	if err != nil {
		log.Fatal(err)
	}
	sim.Attach(impl)
	slog.Info("worker listening", "address", cfg.Address, "id", cfg.ID)

	grpcServer := grpc.NewServer()
	proto.RegisterWorkerServer(grpcServer, impl)
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatal(err)
		}
	}()

	conn, err := grpc.NewClient(*routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := proto.NewRouterClient(conn)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := impl.RunSync(ctx, client); err != nil && ctx.Err() == nil {
		slog.Warn("sync ended", "error", err)
	}
	grpcServer.GracefulStop()
}