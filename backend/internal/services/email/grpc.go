package email

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "orchhub/internal/gen/commonv1"
	emailv1 "orchhub/internal/gen/emailv1"
	"orchhub/internal/services/email/gmail"
)

// GRPCServer implements emailv1.EmailIntegrationServiceServer.
type GRPCServer struct {
	emailv1.UnimplementedEmailIntegrationServiceServer
	S *Service
}

func parseID(field, v string) (uuid.UUID, error) {
	id, err := uuid.Parse(v)
	if err != nil {
		return uuid.Nil, status.Errorf(codes.InvalidArgument, "%s must be a uuid", field)
	}
	return id, nil
}

func (g *GRPCServer) GetProviderConfig(ctx context.Context, _ *emailv1.GetProviderConfigRequest) (*emailv1.ProviderConfig, error) {
	c := g.S.cfg
	return &emailv1.ProviderConfig{Provider: c.GmailProvider, OauthConfigured: c.GmailProvider == "google" && c.GoogleConfigured(), DevAccountsEnabled: c.DevAccounts()}, nil
}

func (g *GRPCServer) ListAccounts(ctx context.Context, r *emailv1.ListAccountsRequest) (*emailv1.ListAccountsResponse, error) {
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	accs, err := g.S.listAccounts(ctx, uid)
	if err != nil {
		return nil, err
	}
	return &emailv1.ListAccountsResponse{Accounts: accs}, nil
}

func (g *GRPCServer) GetAccount(ctx context.Context, r *emailv1.GetAccountRequest) (*emailv1.Account, error) {
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	aid, err := parseID("account_id", r.AccountId)
	if err != nil {
		return nil, err
	}
	a, err := g.S.getAccount(ctx, uid, aid)
	if err != nil {
		return nil, err
	}
	return a.proto(), nil
}

func (g *GRPCServer) GetAuthorizationURL(ctx context.Context, r *emailv1.GetAuthorizationURLRequest) (*emailv1.GetAuthorizationURLResponse, error) {
	if r.State == "" {
		return nil, status.Error(codes.InvalidArgument, "state is required")
	}
	u, err := g.S.authorizationURL(r.State)
	if err != nil {
		return nil, err
	}
	return &emailv1.GetAuthorizationURLResponse{Url: u}, nil
}

func (g *GRPCServer) ExchangeAuthorizationCode(ctx context.Context, r *emailv1.ExchangeAuthorizationCodeRequest) (*emailv1.ExchangeAuthorizationCodeResponse, error) {
	if r.Code == "" {
		return nil, status.Error(codes.InvalidArgument, "code is required")
	}
	return g.S.exchangeCode(ctx, r.Code)
}

func (g *GRPCServer) SaveAccount(ctx context.Context, r *emailv1.SaveAccountRequest) (*emailv1.Account, error) {
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	gid, err := parseID("grant_id", r.GrantId)
	if err != nil {
		return nil, err
	}
	a, err := g.S.consumeGrant(ctx, uid, gid)
	if err != nil {
		return nil, err
	}
	return a.proto(), nil
}

func (g *GRPCServer) ConnectDevAccount(ctx context.Context, r *emailv1.ConnectDevAccountRequest) (*emailv1.Account, error) {
	if !g.S.cfg.DevAccounts() {
		return nil, status.Error(codes.FailedPrecondition, "dev accounts are only available with GMAIL_PROVIDER=fake")
	}
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(r.Email, "@") {
		return nil, status.Error(codes.InvalidArgument, "email required")
	}
	a, err := g.S.saveAccount(ctx, uid, r.Email, tokens{})
	if err != nil {
		return nil, err
	}
	return a.proto(), nil
}

func (g *GRPCServer) DisconnectAccount(ctx context.Context, r *emailv1.DisconnectAccountRequest) (*emailv1.DisconnectAccountResponse, error) {
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	aid, err := parseID("account_id", r.AccountId)
	if err != nil {
		return nil, err
	}
	if err := g.S.disconnect(ctx, uid, aid, r.DeleteData); err != nil {
		return nil, err
	}
	return &emailv1.DisconnectAccountResponse{}, nil
}

func (g *GRPCServer) GetMessage(ctx context.Context, r *emailv1.GetMessageRequest) (*emailv1.GetMessageResponse, error) {
	uid, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	aid, err := parseID("account_id", r.AccountId)
	if err != nil {
		return nil, err
	}
	if r.MessageId == "" {
		return nil, status.Error(codes.InvalidArgument, "message_id is required")
	}
	// The MCP server verifies that account_id belongs to user_id before touching Gmail.
	m, err := g.S.mail.For(uid, aid).GetMessage(ctx, r.MessageId)
	if err != nil {
		return nil, g.S.mapProviderErr(ctx, aid, err)
	}
	return &emailv1.GetMessageResponse{Message: &commonv1.EmailMessage{
		MessageId: m.ID, ThreadId: m.ThreadID, InternalDate: timestamppb.New(m.InternalDate), From: m.From, To: m.To,
		Subject: m.Subject, Snippet: m.Snippet, Body: m.Body, Labels: m.Labels,
	}}, nil
}

// mapProviderErr converts Gmail errors to gRPC codes and records lost authorization.
func (s *Service) mapProviderErr(ctx context.Context, accountID uuid.UUID, err error) error {
	var rl *gmail.RateLimitError
	switch {
	case errors.Is(err, gmail.ErrAuth):
		if e := s.expireAccount(ctx, accountID); e != nil {
			s.log.Warn("mark account expired", "err", e)
		}
		return status.Error(codes.FailedPrecondition, "Gmail authorization expired or was revoked")
	case errors.Is(err, gmail.ErrNotFound):
		return status.Error(codes.NotFound, "not found")
	case errors.As(err, &rl):
		return status.Error(codes.ResourceExhausted, "Gmail rate limited, retry after "+rl.RetryAfter.String())
	}
	return status.Error(codes.Unavailable, "Gmail provider error: "+err.Error())
}
