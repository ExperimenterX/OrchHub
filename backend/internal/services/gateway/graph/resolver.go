// Package graph is the GraphQL API of the gateway. Every resolver derives the user from the authenticated
// context and passes it to the owning service over gRPC; there is no user id argument anywhere, so cross-user
// access is structurally impossible. The gateway holds no domain data: it translates.
package graph

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	graphql "github.com/graph-gophers/graphql-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	applicationv1 "orchhub/internal/gen/applicationv1"
	emailv1 "orchhub/internal/gen/emailv1"
	orchestrationv1 "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/services/gateway/auth"
)

// Users is the gateway's own identity store (implemented by auth.Service).
type Users interface {
	User(ctx context.Context, id uuid.UUID) (auth.UserInfo, error)
	EraseUser(ctx context.Context, id uuid.UUID) error
}

type Root struct {
	Users       Users
	Orch        orchestrationv1.OrchestrationServiceClient
	Email       emailv1.EmailIntegrationServiceClient
	App         applicationv1.ApplicationServiceClient
	MaxPageSize int
}

func NewSchema(r *Root, maxDepth int) (*graphql.Schema, error) {
	return graphql.ParseSchema(Schema, r, graphql.MaxDepth(maxDepth), graphql.UseFieldResolvers(), graphql.UseStringDescriptions())
}

// gqlError carries an extension code the frontend can switch on.
type gqlError struct {
	msg, code string
}

func (e gqlError) Error() string                      { return e.msg }
func (e gqlError) Extensions() map[string]interface{} { return map[string]interface{}{"code": e.code} }

var errUnauth error = gqlError{"not authenticated", "UNAUTHENTICATED"}

func uid(ctx context.Context) (string, error) {
	u, ok := auth.UserID(ctx)
	if !ok {
		return "", errUnauth
	}
	return u.String(), nil
}

func parseID(id graphql.ID) (string, error) {
	u, err := uuid.Parse(string(id))
	if err != nil {
		return "", errors.New("invalid id")
	}
	return u.String(), nil
}

func parseOptID(id *graphql.ID) (string, error) {
	if id == nil || *id == "" {
		return "", nil
	}
	return parseID(*id)
}

// gerr maps a gRPC failure to a client-safe GraphQL error: domain errors keep their message, infrastructure
// errors are logged and reported generically.
func gerr(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.Aborted:
		return gqlError{st.Message(), "VERSION_CONFLICT"}
	case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition, codes.AlreadyExists, codes.PermissionDenied, codes.OutOfRange:
		return errors.New(st.Message())
	case codes.Unimplemented:
		return errors.New("not available")
	case codes.Unavailable, codes.DeadlineExceeded:
		slog.Warn("upstream unavailable", "code", st.Code().String(), "msg", st.Message())
		return errors.New("service temporarily unavailable")
	}
	slog.Error("upstream error", "code", st.Code().String(), "msg", st.Message())
	return errors.New("internal error")
}

func notFound(err error) bool { return status.Code(err) == codes.NotFound }

func ts(t *timestamppb.Timestamp) *graphql.Time {
	if t == nil || (t.Seconds == 0 && t.Nanos == 0) {
		return nil
	}
	return &graphql.Time{Time: t.AsTime().UTC()}
}
func tsv(t *timestamppb.Timestamp) graphql.Time {
	if t == nil {
		return graphql.Time{}
	}
	return graphql.Time{Time: t.AsTime().UTC()}
}
func tp(g *graphql.Time) *timestamppb.Timestamp {
	if g == nil {
		return nil
	}
	return timestamppb.New(g.Time.UTC())
}
func nz(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
func nzi(n int32) *int32 {
	if n == 0 {
		return nil
	}
	return &n
}
func gid(s string) graphql.ID { return graphql.ID(s) }
func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

var windowToEnum = map[string]string{"24h": "LAST_24_HOURS", "7d": "LAST_7_DAYS", "30d": "LAST_30_DAYS", "now": "FROM_NOW"}
var enumToWindow = map[string]string{"LAST_24_HOURS": "24h", "LAST_7_DAYS": "7d", "LAST_30_DAYS": "30d", "FROM_NOW": "now"}

// ---------- User ----------

type userR struct{ u auth.UserInfo }

func (u userR) ID() graphql.ID       { return gid(u.u.ID.String()) }
func (u userR) Email() string        { return u.u.Email }
func (u userR) DisplayName() *string { return nz(u.u.DisplayName) }
func (u userR) PictureUrl() *string  { return nz(u.u.PictureURL) }

func (r *Root) Me(ctx context.Context) (userR, error) {
	id, ok := auth.UserID(ctx)
	if !ok {
		return userR{}, errUnauth
	}
	u, err := r.Users.User(ctx, id)
	if err != nil {
		return userR{}, errors.New("user not found")
	}
	return userR{u}, nil
}

// ---------- templates / orchestrators ----------

type templateR struct{ t *orchestrationv1.Template }

func (t templateR) ID() graphql.ID                 { return gid(t.t.Id) }
func (t templateR) Name() string                   { return t.t.Name }
func (t templateR) Description() string            { return t.t.Description }
func (t templateR) Availability() string           { return strings.ToUpper(t.t.Availability) }
func (t templateR) Icon() string                   { return t.t.Icon }
func (t templateR) RequiredIntegrations() []string { return nonNil(t.t.RequiredIntegrations) }
func (t templateR) RequiredPermissions() []string  { return nonNil(t.t.RequiredPermissions) }

func (r *Root) OrchestratorTemplates(ctx context.Context) ([]templateR, error) {
	if _, err := uid(ctx); err != nil {
		return nil, err
	}
	res, err := r.Orch.ListTemplates(ctx, &orchestrationv1.ListTemplatesRequest{})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]templateR, len(res.Templates))
	for i := range res.Templates {
		out[i] = templateR{res.Templates[i]}
	}
	return out, nil
}

type scheduleR struct{ s *orchestrationv1.Schedule }

func (s scheduleR) Enabled() bool {
	return s.s != nil && s.s.Enabled
}
func (s scheduleR) IntervalMinutes() int32 {
	if s.s == nil {
		return 0
	}
	return s.s.IntervalMinutes
}
func (s scheduleR) NextRunAt() *graphql.Time {
	if s.s == nil {
		return nil
	}
	return ts(s.s.NextRunAt)
}
func (s scheduleR) LastRunAt() *graphql.Time {
	if s.s == nil {
		return nil
	}
	return ts(s.s.LastRunAt)
}

type executionR struct{ e *orchestrationv1.Execution }

func (e executionR) ID() graphql.ID             { return gid(e.e.Id) }
func (e executionR) Kind() string               { return e.e.Kind }
func (e executionR) Status() string             { return e.e.Status }
func (e executionR) Discovered() int32          { return e.e.GetCounters().GetDiscovered() }
func (e executionR) Processed() int32           { return e.e.GetCounters().GetProcessed() }
func (e executionR) Relevant() int32            { return e.e.GetCounters().GetRelevant() }
func (e executionR) ApplicationsCreated() int32 { return e.e.GetCounters().GetAppsCreated() }
func (e executionR) ApplicationsUpdated() int32 { return e.e.GetCounters().GetAppsUpdated() }
func (e executionR) DuplicatesSkipped() int32   { return e.e.GetCounters().GetDuplicates() }
func (e executionR) Failed() int32              { return e.e.GetCounters().GetFailed() }
func (e executionR) Error() *string             { return nz(e.e.Error) }
func (e executionR) CorrelationId() string      { return e.e.CorrelationId }
func (e executionR) CreatedAt() graphql.Time    { return tsv(e.e.CreatedAt) }
func (e executionR) StartedAt() *graphql.Time   { return ts(e.e.StartedAt) }
func (e executionR) FinishedAt() *graphql.Time  { return ts(e.e.FinishedAt) }

type integrationR struct{ a *emailv1.Account }

func (i integrationR) ID() graphql.ID   { return gid(i.a.Id) }
func (i integrationR) Provider() string { return i.a.Provider }
func (i integrationR) Email() string    { return i.a.Email }
func (i integrationR) Status() string   { return i.a.Status }
func (i integrationR) Scopes() []string { return nonNil(i.a.Scopes) }
func (i integrationR) ReadOnly() bool   { return i.a.ReadOnly }
func (i integrationR) NeedsReauth() bool {
	return i.a.NeedsReauth || i.a.Status == "expired" || i.a.Status == "revoked"
}
func (i integrationR) LastSyncedAt() *graphql.Time { return ts(i.a.LastSyncedAt) }
func (i integrationR) CreatedAt() graphql.Time     { return tsv(i.a.CreatedAt) }

type orchestratorR struct {
	i    *orchestrationv1.Instance
	root *Root
}

func (o orchestratorR) ID() graphql.ID           { return gid(o.i.Id) }
func (o orchestratorR) TemplateId() graphql.ID   { return gid(o.i.TemplateId) }
func (o orchestratorR) Name() string             { return o.i.Name }
func (o orchestratorR) Status() string           { return strings.ToUpper(o.i.Status) }
func (o orchestratorR) OnboardingComplete() bool { return o.i.OnboardingComplete }
func (o orchestratorR) HistoryWindow() *string {
	if e, ok := windowToEnum[o.i.HistoryWindow]; ok {
		return &e
	}
	return nil
}
func (o orchestratorR) Health() string {
	if o.i.Health == "" {
		return "unknown"
	}
	return o.i.Health
}
func (o orchestratorR) LastError() *string           { return nz(o.i.LastError) }
func (o orchestratorR) LastSuccessAt() *graphql.Time { return ts(o.i.LastSuccessAt) }
func (o orchestratorR) Schedule() scheduleR          { return scheduleR{o.i.Schedule} }
func (o orchestratorR) CreatedAt() graphql.Time      { return tsv(o.i.CreatedAt) }
func (o orchestratorR) LatestExecution() *executionR {
	if o.i.LatestExecution == nil {
		return nil
	}
	return &executionR{o.i.LatestExecution}
}

// Account is the connected account selected for this orchestrator (nullable). The Email service is the source
// of truth; if it is unreachable the denormalised fields from the instance keep the UI usable.
func (o orchestratorR) Account(ctx context.Context) (*integrationR, error) {
	if o.i.AccountId == "" {
		return nil, nil
	}
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	acc, err := o.root.Email.GetAccount(ctx, &emailv1.GetAccountRequest{UserId: u, AccountId: o.i.AccountId})
	switch {
	case err == nil:
		return &integrationR{acc}, nil
	case notFound(err):
		return nil, nil
	}
	slog.Warn("account lookup failed; using denormalised instance fields", "err", err.Error())
	return &integrationR{&emailv1.Account{Id: o.i.AccountId, Provider: "gmail", Email: o.i.AccountEmail, Status: o.i.AccountStatus, ReadOnly: true}}, nil
}

func (o orchestratorR) RecentExecutions(ctx context.Context, a struct{ Limit int32 }) ([]executionR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	lim := a.Limit
	if lim < 1 || lim > 50 {
		lim = 10
	}
	res, err := o.root.Orch.ListExecutions(ctx, &orchestrationv1.ListExecutionsRequest{UserId: u, InstanceId: o.i.Id, Limit: lim})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]executionR, len(res.Executions))
	for i := range res.Executions {
		out[i] = executionR{res.Executions[i]}
	}
	return out, nil
}

func (r *Root) Orchestrators(ctx context.Context) ([]orchestratorR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	res, err := r.Orch.ListInstances(ctx, &orchestrationv1.ListInstancesRequest{UserId: u})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]orchestratorR, len(res.Instances))
	for i := range res.Instances {
		out[i] = orchestratorR{res.Instances[i], r}
	}
	return out, nil
}

func (r *Root) Orchestrator(ctx context.Context, a struct{ ID graphql.ID }) (*orchestratorR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return nil, err
	}
	i, err := r.Orch.GetInstance(ctx, &orchestrationv1.GetInstanceRequest{UserId: u, InstanceId: id})
	if notFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, gerr(err)
	}
	return &orchestratorR{i, r}, nil
}

func (r *Root) Integrations(ctx context.Context) ([]integrationR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	res, err := r.Email.ListAccounts(ctx, &emailv1.ListAccountsRequest{UserId: u})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]integrationR, len(res.Accounts))
	for i := range res.Accounts {
		out[i] = integrationR{res.Accounts[i]}
	}
	return out, nil
}
