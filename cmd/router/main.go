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
	"cs426.yale.edu/kv/router"
	"google.golang.org/grpc"
)

func main() {
	config := router.DefaultConfig()
	address := flag.String("listen", "127.0.0.1:50051", "router gRPC address")
	flag.IntVar(&config.BlockSize, "block-size", config.BlockSize, "tokens per cache block")
	flag.IntVar(&config.BatchSize, "batch", config.BatchSize, "maximum scheduling batch")
	flag.IntVar(&config.QueueSize, "queue", config.QueueSize, "maximum outstanding requests")
	flag.IntVar(&config.ReplicaLimit, "replicas", config.ReplicaLimit, "copies per shared prefix")
	flag.IntVar(&config.Retries, "retries", config.Retries, "retries per request")
	flag.DurationVar(&config.Window, "window", config.Window, "maximum collection delay")
	flag.DurationVar(&config.Prefill, "prefill", config.Prefill, "estimated cost per uncached token")
	flag.DurationVar(&config.Decode, "decode", config.Decode, "estimated cost per output token")
	flag.DurationVar(&config.Aging, "aging", config.Aging, "priority aging interval")
	flag.DurationVar(&config.HeartbeatTimeout, "heartbeat-timeout", config.HeartbeatTimeout, "membership timeout")
	flag.DurationVar(&config.AttemptTimeout, "attempt-timeout", config.AttemptTimeout, "execution deadline")
	flag.DurationVar(&config.RepairTimeout, "repair-timeout", config.RepairTimeout, "recovery deadline")
	flag.StringVar(&config.Policy, "policy", config.Policy, "placement policy: full, full-no-replication, full-no-packing, prefix-only, least-loaded, round-robin")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		log.Fatal(err)
	}
	impl, err := router.MakeRouterServer(config)
	if err != nil {
		log.Fatal(err)
	}
	server := grpc.NewServer()
	proto.RegisterRouterServer(server, impl)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stopped := make(chan struct{})
	go func() {
		<-ctx.Done()
		impl.Shutdown()
		timer := time.AfterFunc(3*time.Second, server.Stop)
		server.GracefulStop()
		timer.Stop()
		close(stopped)
	}()
	slog.Info("router listening", "address", listener.Addr().String())
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
	<-stopped
	slog.Info("summary", "stats", impl.Stats())
}
