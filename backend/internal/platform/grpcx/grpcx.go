// Package grpcx builds gRPC servers and clients with the cross-cutting behaviour every service needs:
// panic recovery, request logging, correlation-id propagation, standard gRPC health, and retries on
// transient failures. Transport is plaintext inside the compose/cluster network; terminate TLS/mTLS
// at the mesh or add credentials here when deploying (ADR-004).
package grpcx

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"orchhub/internal/platform/corr"
)

type Server struct {
	*grpc.Server
	Health *health.Server
	addr   string
	log    *slog.Logger
}

func NewServer(addr string, log *slog.Logger) *Server {
	s := &Server{addr: addr, log: log, Health: health.NewServer()}
	s.Server = grpc.NewServer(grpc.ChainUnaryInterceptor(s.unary), grpc.MaxRecvMsgSize(8<<20))
	healthpb.RegisterHealthServer(s.Server, s.Health)
	return s
}

func (s *Server) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
	id := corr.FromIncoming(ctx)
	ctx, id = corr.Ensure(corr.With(ctx, id))
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("grpc panic", "method", info.FullMethod, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal error")
		}
		lvl := slog.LevelInfo
		if c := status.Code(err); c != codes.OK && c != codes.NotFound && c != codes.InvalidArgument {
			lvl = slog.LevelWarn
		}
		s.log.Log(ctx, lvl, "grpc", "method", info.FullMethod, "code", status.Code(err).String(), "ms", time.Since(start).Milliseconds(), "corr", id)
	}()
	return h(ctx, req)
}

// Run serves until ctx is cancelled, then drains gracefully.
func (s *Server) Run(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.Health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	go func() {
		<-ctx.Done()
		s.Health.Shutdown()
		done := make(chan struct{})
		go func() { s.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			s.Stop()
		}
	}()
	s.log.Info("grpc listening", "addr", s.addr)
	if err := s.Serve(lis); err != nil && err != grpc.ErrServerStopped {
		return err
	}
	return nil
}

const retryPolicy = `{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":4,"initialBackoff":"0.1s","maxBackoff":"1s","backoffMultiplier":2,"retryableStatusCodes":["UNAVAILABLE"]}}]}`

// Dial returns a lazily-connecting client connection to target ("host:port").
func Dial(target string) (*grpc.ClientConn, error) {
	return grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(retryPolicy),
		grpc.WithChainUnaryInterceptor(propagate, timeout))
}

func propagate(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if id := corr.From(ctx); id != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, corr.Header, id)
	}
	return inv(ctx, method, req, reply, cc, opts...)
}

// timeout gives every call a default deadline so a stuck peer cannot hold a request forever.
func timeout(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
	}
	return inv(ctx, method, req, reply, cc, opts...)
}

// Check probes a peer's standard gRPC health endpoint (used for readiness).
func Check(ctx context.Context, cc *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r, err := healthpb.NewHealthClient(cc).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if r.Status != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("peer status %s", r.Status)
	}
	return nil
}
