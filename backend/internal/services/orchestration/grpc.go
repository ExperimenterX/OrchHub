package orchestration

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "orchhub/internal/gen/orchestrationv1"
)

// Server adapts Service to the generated gRPC interface. Every call is scoped by the caller-supplied user_id
// (authenticated by the gateway); unknown and foreign ids are both NOT_FOUND.
type Server struct {
	pb.UnimplementedOrchestrationServiceServer
	S *Service
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err // already a gRPC status (e.g. from a peer)
	}
	switch {
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrNeedsReauth), errors.Is(err, ErrState), errors.Is(err, ErrUnavailable), errors.Is(err, ErrGateClosed):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	}
	return status.Error(codes.Internal, "internal error")
}

func uid(s, what string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, status.Errorf(codes.InvalidArgument, "invalid %s", what)
	}
	return id, nil
}

func (g *Server) ListTemplates(ctx context.Context, _ *pb.ListTemplatesRequest) (*pb.ListTemplatesResponse, error) {
	t, err := g.S.ListTemplates(ctx)
	return &pb.ListTemplatesResponse{Templates: t}, mapErr(err)
}

func (g *Server) ListInstances(ctx context.Context, r *pb.ListInstancesRequest) (*pb.ListInstancesResponse, error) {
	u, err := uid(r.UserId, "user_id")
	if err != nil {
		return nil, err
	}
	i, err := g.S.ListInstances(ctx, u)
	return &pb.ListInstancesResponse{Instances: i}, mapErr(err)
}

func (g *Server) GetInstance(ctx context.Context, r *pb.GetInstanceRequest) (*pb.Instance, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	i, err := g.S.GetInstance(ctx, u, id)
	return i, mapErr(err)
}

func userAndInstance(user, inst string) (uuid.UUID, uuid.UUID, error) {
	u, err := uid(user, "user_id")
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := uid(inst, "instance_id")
	return u, id, err
}

func (g *Server) ActivateOrchestrator(ctx context.Context, r *pb.ActivateOrchestratorRequest) (*pb.Instance, error) {
	u, err := uid(r.UserId, "user_id")
	if err != nil {
		return nil, err
	}
	i, err := g.S.ActivateOrchestrator(ctx, u, r.TemplateId)
	return i, mapErr(err)
}

func (g *Server) ConfigureHistoricalImport(ctx context.Context, r *pb.ConfigureHistoricalImportRequest) (*pb.Instance, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	acc, err := uid(r.AccountId, "account_id")
	if err != nil {
		return nil, err
	}
	i, err := g.S.ConfigureHistoricalImport(ctx, u, id, acc, r.HistoryWindow)
	return i, mapErr(err)
}

func (g *Server) StartTracking(ctx context.Context, r *pb.StartTrackingRequest) (*pb.Execution, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	e, err := g.S.StartTracking(ctx, u, id)
	return e, mapErr(err)
}

func (g *Server) SetInstanceStatus(ctx context.Context, r *pb.SetInstanceStatusRequest) (*pb.Instance, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	i, err := g.S.SetStatus(ctx, u, id, r.Action)
	return i, mapErr(err)
}

func (g *Server) UpdateSchedule(ctx context.Context, r *pb.UpdateScheduleRequest) (*pb.Instance, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	i, err := g.S.UpdateSchedule(ctx, u, id, int(r.IntervalMinutes))
	return i, mapErr(err)
}

func (g *Server) TriggerSync(ctx context.Context, r *pb.TriggerSyncRequest) (*pb.Execution, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	e, err := g.S.TriggerSync(ctx, u, id)
	return e, mapErr(err)
}

func (g *Server) ListExecutions(ctx context.Context, r *pb.ListExecutionsRequest) (*pb.ListExecutionsResponse, error) {
	u, id, err := userAndInstance(r.UserId, r.InstanceId)
	if err != nil {
		return nil, err
	}
	e, err := g.S.ListExecutions(ctx, u, id, int(r.Limit))
	return &pb.ListExecutionsResponse{Executions: e}, mapErr(err)
}
