package application

import (
	"context"
	"errors"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "orchhub/internal/gen/applicationv1"
)

// Server implements ApplicationService over the Store. All user_id values arrive from authenticated callers
// (gateway) or from the AI Service's server-side execution context - never from model output.
type Server struct {
	pb.UnimplementedApplicationServiceServer
	Store *Store
	Log   *slog.Logger
}

// out maps non-gRPC errors to INTERNAL (details are logged, not leaked).
func (s *Server) out(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	if s.Log != nil {
		s.Log.Error("application rpc failed", "err", err.Error())
	}
	return status.Error(codes.Internal, "internal error")
}

func (s *Server) ListApplications(ctx context.Context, req *pb.ListApplicationsRequest) (*pb.ListApplicationsResponse, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	f, err := FilterFromProto(req.Filter)
	if err != nil {
		return nil, err
	}
	var so Sort
	if req.Sort != nil {
		so = Sort{Field: req.Sort.Field, Desc: req.Sort.Desc}
	}
	res, err := s.Store.List(ctx, user, f, so, Page{Page: int(req.Page), PageSize: int(req.PageSize)})
	if err != nil {
		return nil, s.out(err)
	}
	rows := make([]*pb.Application, 0, len(res.Rows))
	for _, a := range res.Rows {
		rows = append(rows, a.proto())
	}
	return &pb.ListApplicationsResponse{Rows: rows, Total: int32(res.Total), Page: int32(res.Page), PageSize: int32(res.PageSize)}, nil
}

func (s *Server) GetApplication(ctx context.Context, req *pb.GetApplicationRequest) (*pb.ApplicationDetail, error) {
	user, id, err := userAndApp(req.UserId, req.ApplicationId)
	if err != nil {
		return nil, err
	}
	d, err := s.Store.Detail(ctx, s.Store.Pool, user, id, int(req.EventLimit))
	return d, s.out(err)
}

func userAndApp(u, a string) (uuid.UUID, uuid.UUID, error) {
	user, err := parseUUID("user_id", u)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	app, err := parseUUID("application_id", a)
	return user, app, err
}

func (s *Server) UpdateApplication(ctx context.Context, req *pb.UpdateApplicationRequest) (*pb.ApplicationDetail, error) {
	d, err := s.Store.Update(ctx, req)
	return d, s.out(err)
}

func (s *Server) DeleteApplication(ctx context.Context, req *pb.DeleteApplicationRequest) (*pb.DeleteApplicationResponse, error) {
	user, id, err := userAndApp(req.UserId, req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if err := s.Store.Delete(ctx, user, id); err != nil {
		return nil, s.out(err)
	}
	return &pb.DeleteApplicationResponse{}, nil
}

func (s *Server) ListEvents(ctx context.Context, req *pb.ListEventsRequest) (*pb.ListEventsResponse, error) {
	user, id, err := userAndApp(req.UserId, req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if _, err := loadApp(ctx, s.Store.Pool, user, id, false); err != nil {
		return nil, s.out(err)
	}
	evs, err := listEvents(ctx, s.Store.Pool, user, id, int(req.Limit), int(req.Offset))
	return &pb.ListEventsResponse{Events: evs}, s.out(err)
}

func (s *Server) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	var app, inst *uuid.UUID
	if req.ApplicationId != "" {
		id, err := parseUUID("application_id", req.ApplicationId)
		if err != nil {
			return nil, err
		}
		if _, err := loadApp(ctx, s.Store.Pool, user, id, false); err != nil {
			return nil, s.out(err)
		}
		app = &id
	}
	if req.OrchestratorInstanceId != "" {
		id, err := parseUUID("orchestrator_instance_id", req.OrchestratorInstanceId)
		if err != nil {
			return nil, err
		}
		inst = &id
	}
	tasks, err := listTasks(ctx, s.Store.Pool, user, app, req.Status, inst, int(req.Limit))
	return &pb.ListTasksResponse{Tasks: tasks}, s.out(err)
}

func (s *Server) UpdateTask(ctx context.Context, req *pb.UpdateTaskRequest) (*pb.UpdateTaskResponse, error) {
	if err := s.Store.UpdateTask(ctx, req); err != nil {
		return nil, s.out(err)
	}
	return &pb.UpdateTaskResponse{}, nil
}

func optInstance(s string) (*uuid.UUID, error) {
	if s == "" {
		return nil, nil
	}
	id, err := parseUUID("orchestrator_instance_id", s)
	return &id, err
}

func (s *Server) GetSummary(ctx context.Context, req *pb.GetSummaryRequest) (*pb.Summary, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	inst, err := optInstance(req.OrchestratorInstanceId)
	if err != nil {
		return nil, err
	}
	sm, err := s.Store.Summarize(ctx, user, inst)
	return sm, s.out(err)
}

func (s *Server) ListReviewItems(ctx context.Context, req *pb.ListReviewItemsRequest) (*pb.ListReviewItemsResponse, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	inst, err := optInstance(req.OrchestratorInstanceId)
	if err != nil {
		return nil, err
	}
	items, err := s.Store.Reviews(ctx, user, inst)
	return &pb.ListReviewItemsResponse{Items: items}, s.out(err)
}

func (s *Server) ResolveReview(ctx context.Context, req *pb.ResolveReviewRequest) (*pb.ResolveReviewResponse, error) {
	if err := s.Store.ResolveReview(ctx, req); err != nil {
		return nil, s.out(err)
	}
	return &pb.ResolveReviewResponse{}, nil
}

func (s *Server) DeleteUserData(ctx context.Context, req *pb.DeleteUserDataRequest) (*pb.DeleteUserDataResponse, error) {
	if err := s.Store.DeleteUserData(ctx, req); err != nil {
		return nil, s.out(err)
	}
	return &pb.DeleteUserDataResponse{}, nil
}

// ---- agent operations ----

func (s *Server) FindApplications(ctx context.Context, req *pb.FindApplicationsRequest) (*pb.FindApplicationsResponse, error) {
	r, err := s.Store.Find(ctx, req)
	return r, s.out(err)
}

func (s *Server) CreateApplication(ctx context.Context, req *pb.CreateApplicationRequest) (*pb.MutationResult, error) {
	r, err := s.Store.Create(ctx, req)
	return r, s.out(err)
}

func (s *Server) UpdateApplicationStatus(ctx context.Context, req *pb.UpdateApplicationStatusRequest) (*pb.MutationResult, error) {
	r, err := s.Store.UpdateStatus(ctx, req)
	return r, s.out(err)
}

func (s *Server) RecordApplicationEvent(ctx context.Context, req *pb.RecordApplicationEventRequest) (*pb.MutationResult, error) {
	r, err := s.Store.RecordEvent(ctx, req)
	return r, s.out(err)
}

func (s *Server) CreateApplicationTask(ctx context.Context, req *pb.CreateApplicationTaskRequest) (*pb.MutationResult, error) {
	r, err := s.Store.CreateTask(ctx, req)
	return r, s.out(err)
}

func (s *Server) RequestManualReview(ctx context.Context, req *pb.RequestManualReviewRequest) (*pb.MutationResult, error) {
	r, err := s.Store.RequestReview(ctx, req)
	return r, s.out(err)
}
