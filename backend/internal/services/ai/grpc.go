package ai

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	aiv1 "orchhub/internal/gen/aiv1"
	"orchhub/internal/services/ai/extract"
)

// GRPC implements aiv1.AIServiceServer.
type GRPC struct {
	aiv1.UnimplementedAIServiceServer
	Extractor extract.Extractor
	Provider  string
}

func (g *GRPC) GetStatus(ctx context.Context, _ *aiv1.GetStatusRequest) (*aiv1.GetStatusResponse, error) {
	r := &aiv1.GetStatusResponse{Provider: strings.ToLower(g.Provider), Model: g.Extractor.Model(), Ready: true}
	if err := g.Extractor.Ready(); err != nil {
		r.Ready, r.Reason = false, err.Error()
	}
	return r, nil
}

func (g *GRPC) Extract(ctx context.Context, req *aiv1.ExtractRequest) (*aiv1.ExtractResponse, error) {
	if req.GetMessage() == nil {
		return nil, status.Error(codes.InvalidArgument, "message is required")
	}
	if err := g.Extractor.Ready(); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	x, err := g.Extractor.Extract(ctx, extract.FromProto(req.Message))
	switch {
	case errors.Is(err, extract.ErrContentGate):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, extract.ErrInvalid):
		return nil, status.Error(codes.Internal, "model returned an invalid extraction")
	case err != nil:
		return nil, status.Error(codes.Unavailable, "extraction failed")
	}
	return &aiv1.ExtractResponse{Extraction: extract.ToProto(x, g.Extractor.Model())}, nil
}
