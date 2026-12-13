// Copyright The Dagu Authors
// SPDX-License-Identifier: GPL-3.0-or-later

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/dagucloud/dagu/v2/internal/cmn/logger"
	"github.com/dagucloud/dagu/v2/internal/cmn/logger/tag"
	"github.com/dagucloud/dagu/v2/internal/connection"
	"github.com/dagucloud/dagu/v2/internal/connection/broker"
	"github.com/dagucloud/dagu/v2/internal/connection/toolcatalog"
	"github.com/dagucloud/dagu/v2/internal/dagrun"
	"github.com/dagucloud/dagu/v2/internal/dispatch"
	"github.com/dagucloud/dagu/v2/internal/ir"
	"github.com/dagucloud/dagu/v2/internal/runctx"
	"github.com/dagucloud/dagu/v2/internal/serviceregistry"
	"github.com/dagucloud/dagu/v2/internal/spec"
	coordinatorv1 "github.com/dagucloud/dagu/v2/proto/coordinator/v1"
)

// Spec 095, "On a Worker". The coordinator holds the credentials of the MCP
// servers of the steps on workers: it checks the caller, the lease of the
// attempt, and the step's mcp_servers, and lists and calls through the
// gateway of a local run, which removes every stored value from what the
// worker gets.

const (
	mcpDenied = "mcp gateway access denied"
	// MaxMCPCallBytes bounds the request of a call, which a worker does not
	// send above it.
	MaxMCPCallBytes = 1 << 20
	// maxMCPSessions bounds the sessions of the coordinator.
	maxMCPSessions = 128
	// mcpSessionIdle closes a session after a time without a listing or a
	// call.
	mcpSessionIdle = 5 * time.Minute
	// mcpPageBytes bounds a page of a listing.
	mcpPageBytes = 4 << 20
	// mcpCallTimeout bounds a call at the coordinator.
	mcpCallTimeout = 35 * time.Second
)

// MCPGatewayClient carries the listings and calls of the MCP gateway of a
// run on a worker to the coordinator.
type MCPGatewayClient interface {
	// ListMCPTools sends req to owner, or to any coordinator when owner is
	// empty. An error from the coordinator keeps its gRPC status.
	ListMCPTools(ctx context.Context, owner serviceregistry.HostInfo, req *coordinatorv1.ListMCPToolsRequest) (*coordinatorv1.ListMCPToolsResponse, error)
	// CallMCPTool sends req to owner, or to any coordinator when owner is
	// empty, and to no other coordinator once one may have received it.
	CallMCPTool(ctx context.Context, owner serviceregistry.HostInfo, req *coordinatorv1.CallMCPToolRequest) (*coordinatorv1.CallMCPToolResponse, error)
}

var _ MCPGatewayClient = (*clientImpl)(nil)

func (cli *clientImpl) ListMCPTools(ctx context.Context, owner serviceregistry.HostInfo, req *coordinatorv1.ListMCPToolsRequest) (*coordinatorv1.ListMCPToolsResponse, error) {
	var resp *coordinatorv1.ListMCPToolsResponse
	err := cli.callMCP(ctx, owner, false, func(ctx context.Context, client coordinatorv1.CoordinatorServiceClient) error {
		var err error
		resp, err = client.ListMCPTools(ctx, req)
		return err
	})
	return resp, err
}

func (cli *clientImpl) CallMCPTool(ctx context.Context, owner serviceregistry.HostInfo, req *coordinatorv1.CallMCPToolRequest) (*coordinatorv1.CallMCPToolResponse, error) {
	var resp *coordinatorv1.CallMCPToolResponse
	err := cli.callMCP(ctx, owner, true, func(ctx context.Context, client coordinatorv1.CoordinatorServiceClient) error {
		var err error
		resp, err = client.CallMCPTool(ctx, req)
		return err
	})
	return resp, err
}

// errMCPCallSent ends a call that a coordinator may have received, so no
// other coordinator gets it again.
var errMCPCallSent = errors.New("the coordinator did not answer the call")

// callMCP runs send on owner, or on any coordinator when owner is empty.
// With once, send runs at most once, since a tool call can have an effect.
func (cli *clientImpl) callMCP(ctx context.Context, owner serviceregistry.HostInfo, once bool, send func(context.Context, coordinatorv1.CoordinatorServiceClient) error) error {
	if !emptyCoordinatorOwner(owner) && !completeCoordinatorOwner(owner) {
		return fmt.Errorf("mcp gateway owner coordinator endpoint is incomplete")
	}
	sent := false
	call := func(ctx context.Context, _ serviceregistry.HostInfo, client *client) error {
		if once && sent {
			return errMCPCallSent
		}
		sent = true
		return send(ctx, client.client)
	}
	if completeCoordinatorOwner(owner) {
		// The call runs on ctx, not on a share of its deadline per member.
		return cli.callOwner(ctx, owner, true, call)
	}
	members, err := cli.getCoordinatorMembers(ctx)
	if err != nil {
		return err
	}
	return cli.attemptCall(ctx, members, call)
}

// mcpAuth is a listing or a call that passed the checks of the coordinator.
type mcpAuth struct {
	id      relayIdentity
	lease   *dispatch.DAGRunLease
	attempt dagrun.Attempt
	dag     *ir.DAG
	conn    *connection.Connection
	// entries are the entries of mcp_servers that name conn in each step of
	// the DAG with the step's name.
	entries []ir.MCPServer
}

func mcpIdentity(caller *coordinatorv1.MCPCaller) relayIdentity {
	return relayIdentity{
		workerID: caller.GetWorkerId(), attemptKey: caller.GetAttemptKey(), attemptID: caller.GetAttemptId(),
		claimToken: caller.GetClaimToken(), dagName: caller.GetDagName(), stepName: caller.GetStepName(),
	}
}

// ListMCPTools answers one page of the tool catalog of a connection that the
// caller's step names in mcp_servers. A failure is an MCPGatewayError of the
// answer.
func (h *Handler) ListMCPTools(ctx context.Context, req *coordinatorv1.ListMCPToolsRequest) (*coordinatorv1.ListMCPToolsResponse, error) {
	ctx, auth, refusal := h.authorizeMCP(ctx, mcpIdentity(req.GetCaller()), req.GetConnection())
	if refusal != nil {
		return &coordinatorv1.ListMCPToolsResponse{Error: refusal}, nil
	}
	session, release, refusal := h.mcpSession(ctx, auth)
	if refusal != nil {
		return &coordinatorv1.ListMCPToolsResponse{Error: refusal}, nil
	}
	defer release()
	ctx, refused := withLocalDialGuard(ctx)
	catalog, err := session.attempt.Tools(ctx, auth.conn)
	if refused.Load() {
		return &coordinatorv1.ListMCPToolsResponse{Error: errLocalServer(auth.conn)}, nil
	}
	if err != nil {
		return &coordinatorv1.ListMCPToolsResponse{Error: mcpFailure(err, "")}, nil
	}
	resp := mcpPage(auth.conn, catalog, req.GetCursor())
	if req.GetCursor() == "" {
		resp.Account = h.connectionAccount(ctx, auth.conn)
	}
	return resp, nil
}

// mcpPage returns the page of catalog that cursor starts, or a restart when
// cursor comes from another catalog of conn.
func mcpPage(conn *connection.Connection, catalog *connection.Catalog, cursor string) *coordinatorv1.ListMCPToolsResponse {
	revision := fmt.Sprintf("%s/%d/%d", conn.ID, catalog.Generation, catalog.ListedAt.UnixNano())
	start := 0
	if cursor != "" {
		rev, offset, ok := strings.Cut(cursor, "@")
		n, err := strconv.Atoi(offset)
		if !ok || rev != revision || err != nil || n <= 0 || n > len(catalog.Tools) {
			return &coordinatorv1.ListMCPToolsResponse{Restart: true}
		}
		start = n
	}
	resp := &coordinatorv1.ListMCPToolsResponse{
		ConnectionId: conn.ID,
		Generation:   catalog.Generation,
		AgeMs:        max(time.Since(catalog.ListedAt).Milliseconds(), 0),
	}
	// The room left for the tools keeps space for the cursor and the
	// framing of each tool.
	room := mcpPageBytes - proto.Size(resp) - len(revision) - 32
	for i := start; i < len(catalog.Tools); i++ {
		tool := catalog.Tools[i]
		item := &coordinatorv1.MCPTool{
			Name: tool.Name, Description: tool.Description,
			InputSchema: tool.InputSchema, Annotations: tool.Annotations, Hash: tool.Hash,
		}
		size := proto.Size(item) + 8
		if i > start && size > room {
			resp.NextCursor = revision + "@" + strconv.Itoa(i)
			break
		}
		room -= size
		resp.Tools = append(resp.Tools, item)
	}
	return resp
}

// CallMCPTool sends one tool call of the caller's step to the server of a
// connection that the step names in mcp_servers, and answers its result.
// Each request has a line in the process log.
func (h *Handler) CallMCPTool(ctx context.Context, req *coordinatorv1.CallMCPToolRequest) (*coordinatorv1.CallMCPToolResponse, error) {
	start := time.Now()
	resp, auth := h.callMCPTool(ctx, req)
	outcome := "ok"
	switch {
	case resp.GetError() != nil:
		outcome = resp.GetError().GetOutcome()
	case resp.GetIsError():
		outcome = "tool_error"
	}
	id := mcpIdentity(req.GetCaller())
	var runID string
	if auth != nil {
		runID = auth.lease.DAGRun.ID
	}
	logger.Info(ctx, "MCP gateway call",
		slog.String("action", "mcp_gateway_call"),
		tag.RunID(runID),
		tag.DAG(id.dagName),
		tag.Step(id.stepName),
		tag.WorkerID(id.workerID),
		slog.String("connection", req.GetConnection()),
		tag.Tool(req.GetTool()),
		slog.String("outcome", outcome),
		slog.Int64("ms", time.Since(start).Milliseconds()),
		slog.Int("requestBytes", len(req.GetArguments())),
		slog.Int("resultBytes", proto.Size(resp)))
	return resp, nil
}

// callMCPTool runs a call, and returns its answer and, once the call passed
// the checks of the caller, what they found.
func (h *Handler) callMCPTool(ctx context.Context, req *coordinatorv1.CallMCPToolRequest) (*coordinatorv1.CallMCPToolResponse, *mcpAuth) {
	refuse := func(err *coordinatorv1.MCPGatewayError) *coordinatorv1.CallMCPToolResponse {
		return &coordinatorv1.CallMCPToolResponse{Error: err}
	}
	if proto.Size(req) > MaxMCPCallBytes {
		return refuse(mcpRefusal(runctx.MCPRequestTooLarge, "the call is over %d MiB", MaxMCPCallBytes>>20)), nil
	}
	ctx, auth, refusal := h.authorizeMCP(ctx, mcpIdentity(req.GetCaller()), req.GetConnection())
	if refusal != nil {
		return refuse(refusal), nil
	}
	tool := req.GetTool()
	// Each step of the name allows the tool, since the request cannot tell
	// which one sent it. Every tool of an mcp connection is a write tool.
	if slices.ContainsFunc(auth.entries, func(e ir.MCPServer) bool { return e.Tools != nil && !slices.Contains(e.Tools, tool) }) {
		return refuse(mcpRefusal(runctx.MCPToolNotOffered, "the step %q does not offer the tool %q of connection %q", auth.id.stepName, tool, auth.conn.Name)), auth
	}
	if slices.ContainsFunc(auth.entries, func(e ir.MCPServer) bool { return !slices.Contains(e.Unattended, tool) }) {
		return refuse(mcpRefusal(runctx.MCPApprovalRequired,
			"the tool %q of connection %q is a write tool that unattended does not name", tool, auth.conn.Name)), auth
	}
	if req.GetConnectionId() != auth.conn.ID {
		return refuse(mcpRefusal(runctx.MCPConnectionChanged,
			"connection %q was rotated, reconnected, removed, or replaced since the attempt started", auth.conn.Name)), auth
	}
	session, release, refusal := h.mcpSession(ctx, auth)
	if refusal != nil {
		return refuse(refusal), auth
	}
	defer release()

	ctx, cancel := context.WithTimeout(ctx, mcpCallTimeout)
	defer cancel()
	var ended atomic.Bool
	go h.watchMCPCall(ctx, auth, &ended, cancel)
	select {
	case session.turn <- struct{}{}:
		defer func() { <-session.turn }()
	case <-ctx.Done():
		return refuse(mcpEndedCall(&ended)), auth
	}
	ctx, refused := withLocalDialGuard(ctx)
	generation := req.GetGeneration()
	err := session.attempt.Check(ctx, auth.conn, generation)
	var res *runctx.MCPResult
	if err == nil {
		res, err = session.attempt.Call(ctx, auth.conn, generation, tool, req.GetArguments())
	}
	switch {
	case ended.Load():
		return refuse(mcpEndedCall(&ended)), auth
	case refused.Load():
		return refuse(errLocalServer(auth.conn)), auth
	case err != nil:
		return refuse(mcpFailure(err, runctx.MCPUpstreamUnavailable)), auth
	}
	return &coordinatorv1.CallMCPToolResponse{Text: res.Text, StructuredContent: res.Structured, IsError: res.IsError}, auth
}

// mcpEndedCall is the refusal of a call that ended because a check of its
// attempt failed while it ran, or that did not start in time.
func mcpEndedCall(ended *atomic.Bool) *coordinatorv1.MCPGatewayError {
	if ended.Load() {
		return mcpRefusal(runctx.MCPConnectionForbidden, "%s: the lease of the attempt, the attempt, or the step ended during the call", mcpDenied)
	}
	return mcpRefusal(runctx.MCPUpstreamUnavailable, "the call did not start in time")
}

// watchMCPCall checks the lease, the attempt, and the step of a call again
// at each interval while it runs, and ends it when a check refuses them, or
// when relayTransientChecks checks in a row fail with an error of the
// storage. A failure of the lease or the attempt also closes the attempt's
// sessions.
func (h *Handler) watchMCPCall(ctx context.Context, auth *mcpAuth, ended *atomic.Bool, cancel context.CancelFunc) {
	interval := h.relayRecheckInterval
	if interval <= 0 {
		interval = defaultRelayRecheckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stepOnly, err := h.recheckMCP(ctx, auth)
			if err == nil || ctx.Err() != nil {
				failures = 0
				continue
			}
			if transientRelayCheck(err) {
				if failures++; failures < relayTransientChecks {
					continue
				}
			}
			logger.Warn(ctx, "MCP gateway call ended: a check of its attempt failed", tag.AttemptKey(auth.id.attemptKey), tag.Error(err))
			ended.Store(true)
			cancel()
			if !stepOnly {
				h.mcpSessions.end(auth.id.attemptKey)
			}
			return
		}
	}
}

// recheckMCP runs the checks of the lease, the attempt, and the step again,
// with the attempt and the DAG that the call was authorized with. A failure
// is of the step alone when stepOnly is true.
func (h *Handler) recheckMCP(ctx context.Context, auth *mcpAuth) (stepOnly bool, err error) {
	if _, err := h.mcpLease(ctx, auth.id); err != nil {
		return false, err
	}
	runStatus, err := relayAttemptStatus(ctx, auth.attempt, mcpDenied)
	if err != nil {
		return false, err
	}
	return true, relayStepLive(auth.dag, runStatus, auth.id.stepName, mcpDenied)
}

// authorizeMCP runs the checks of Spec 095 "On a Worker" for a listing or a
// call of id's step on the connection connName. It returns ctx addressing the
// attempt's project, or the refusal.
func (h *Handler) authorizeMCP(ctx context.Context, id relayIdentity, connName string) (context.Context, *mcpAuth, *coordinatorv1.MCPGatewayError) {
	if !h.connectionsEnabled {
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden,
			"connections are not enabled on the coordinator; set experimental_connections: true on it to use them")
	}
	if h.mcpGateway == nil || h.connectionStore == nil {
		return ctx, nil, mcpRefusal(runctx.MCPGatewayUnavailable, "the coordinator has no MCP gateway")
	}
	if id.stepName == "" || connName == "" {
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "%s: step_name and connection are required", mcpDenied)
	}
	lease, err := h.mcpLease(ctx, id)
	if err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	if ctx, err = h.inProject(ctx, lease.Project); err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	attempt, err := h.authorizedAttempt(ctx, lease, mcpDenied)
	if err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	runStatus, err := relayAttemptStatus(ctx, attempt, mcpDenied)
	if err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	dag, err := h.authorizedDAG(ctx, attempt, "", mcpDenied)
	if err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	// The status of the attempt holds the steps of its own DAG only, so a
	// step of a child DAG uses the gateway only in an attempt of its own.
	if id.dagName != "" && id.dagName != dag.Name {
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden,
			"%s: only a step of the DAG %q of the attempt uses the MCP gateway; dispatch the child DAG %q to a worker of its own, such as with worker_selector",
			mcpDenied, dag.Name, id.dagName)
	}
	if err := relayStepLive(dag, runStatus, id.stepName, mcpDenied); err != nil {
		return ctx, nil, mcpStatusRefusal(err)
	}
	found, entries := spec.MCPServerSteps(dag, id.stepName, connName)
	switch {
	case !found:
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "%s: the DAG %q has no step %q", mcpDenied, dag.Name, id.stepName)
	case entries == nil:
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden,
			"%s: a step %q of the DAG %q does not name the connection %q in mcp_servers", mcpDenied, id.stepName, dag.Name, connName)
	}
	owner, ok := h.connectionOwner(ctx, dag)
	if !ok {
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "connection %q: the DAG's workspace labels name no single valid workspace", connName)
	}
	conn, err := h.connectionStore.Get(ctx, connection.Key{Workspace: owner, Name: connName})
	switch {
	case errors.Is(err, connection.ErrNotFound):
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "connection %q does not resolve in the run's project", connName)
	case err != nil:
		return ctx, nil, mcpRefusal(runctx.MCPUpstreamUnavailable, "connection %q cannot be read", connName)
	case conn.Provider != connection.ProviderMCP:
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "connection %q is not an mcp connection", connName)
	}
	// The coordinator dials the server, so a resource on its own host is
	// refused here too, by its name; the dialer refuses it by its address.
	if err := conn.AdmitOnWorker(); err != nil {
		return ctx, nil, mcpRefusal(runctx.MCPConnectionForbidden, "%s", err.Error())
	}
	return ctx, &mcpAuth{id: id, lease: lease, attempt: attempt, dag: dag, conn: conn, entries: entries}, nil
}

// mcpLease runs the identity checks 1 and 2 of Spec 094 for id: the caller
// proves the dispatch of the attempt and holds its fresh lease.
func (h *Handler) mcpLease(ctx context.Context, id relayIdentity) (*dispatch.DAGRunLease, error) {
	// Such a call is refused whatever the lease holds, so it is refused
	// before the lease is read and tells nothing about the attempt.
	if id.claimToken == "" && h.callerCertificate(ctx) == nil {
		return nil, status.Errorf(codes.PermissionDenied, "%s: a worker on the peer token must send the attempt's claim token", mcpDenied)
	}
	lease, err := h.heldLease(ctx, id.workerID, id.attemptKey, id.attemptID, mcpDenied)
	if err != nil {
		return nil, err
	}
	if !h.dispatchedToCaller(ctx, lease, id.claimToken) {
		return nil, status.Error(codes.PermissionDenied, mcpDenied)
	}
	return lease, nil
}

// mcpSession returns the session of auth's attempt, step, and connection,
// opened when none is, and the func that releases it. With maxMCPSessions
// open, it first closes those of attempts whose lease is gone.
func (h *Handler) mcpSession(ctx context.Context, auth *mcpAuth) (*mcpSession, func(), *coordinatorv1.MCPGatewayError) {
	key := mcpSessionKey{attemptKey: auth.id.attemptKey, step: auth.id.stepName, connection: auth.conn.Name}
	if session, release, ok := h.mcpSessions.acquire(key, h.mcpGateway); ok {
		return session, release, nil
	}
	for _, attemptKey := range h.mcpSessions.attempts() {
		if _, err := h.dagRunLeaseStore.Get(ctx, attemptKey); errors.Is(err, dispatch.ErrDAGRunLeaseNotFound) {
			h.mcpSessions.end(attemptKey)
		}
	}
	if session, release, ok := h.mcpSessions.acquire(key, h.mcpGateway); ok {
		return session, release, nil
	}
	return nil, nil, mcpRefusal(runctx.MCPGatewayBusy, "the coordinator has %d sessions of the MCP gateway open", h.mcpSessions.limit())
}

// mcpSessionKey names the session of one step of an attempt with one
// connection.
type mcpSessionKey struct {
	attemptKey string
	step       string
	connection string
}

// mcpSession is the gateway's attempt of one step with one connection on the
// coordinator, which keeps each token that it sends removed from its later
// answers. turn lets one call run at a time.
type mcpSession struct {
	attempt runctx.MCPAttempt
	turn    chan struct{}
	users   int
	closed  bool
	idle    *time.Timer
}

// mcpSessions holds the open sessions of the coordinator. A session closes
// after mcpSessionIdle without a listing or a call, and when its attempt's
// lease is found gone.
type mcpSessions struct {
	mu   sync.Mutex
	open map[mcpSessionKey]*mcpSession
	// max overrides maxMCPSessions when positive.
	max int
}

func (s *mcpSessions) limit() int {
	if s.max > 0 {
		return s.max
	}
	return maxMCPSessions
}

// acquire returns the session of key, opening it with gateway when the
// coordinator has room, and the func that releases it. It reports false when
// the session would be new and the coordinator has no room.
func (s *mcpSessions) acquire(key mcpSessionKey, gateway runctx.MCPGateway) (*mcpSession, func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.open[key]
	if session == nil {
		if len(s.open) >= s.limit() {
			return nil, nil, false
		}
		if s.open == nil {
			s.open = make(map[mcpSessionKey]*mcpSession)
		}
		session = &mcpSession{attempt: gateway.Attempt(key.step), turn: make(chan struct{}, 1)}
		s.open[key] = session
	}
	if session.idle != nil {
		session.idle.Stop()
	}
	session.users++
	var once sync.Once
	return session, func() { once.Do(func() { s.release(key, session) }) }, true
}

// release ends one use of session, and closes it once unused when it was
// closed meanwhile, or after mcpSessionIdle otherwise.
func (s *mcpSessions) release(key mcpSessionKey, session *mcpSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session.users--; session.users > 0 {
		return
	}
	if session.closed {
		session.attempt.End()
		return
	}
	session.idle = time.AfterFunc(mcpSessionIdle, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.open[key] == session && session.users == 0 {
			delete(s.open, key)
			session.attempt.End()
		}
	})
}

// attempts returns the attempts that have a session open.
func (s *mcpSessions) attempts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for key := range s.open {
		if !slices.Contains(keys, key.attemptKey) {
			keys = append(keys, key.attemptKey)
		}
	}
	return keys
}

// end closes the sessions of the attempt: at once when unused, and
// otherwise when their last use ends.
func (s *mcpSessions) end(attemptKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, session := range s.open {
		if key.attemptKey != attemptKey {
			continue
		}
		delete(s.open, key)
		session.closed = true
		if session.users == 0 {
			if session.idle != nil {
				session.idle.Stop()
			}
			session.attempt.End()
		}
	}
}

// mcpRefusal returns the MCPGatewayError of outcome, whose message starts
// with the outcome and a colon.
func mcpRefusal(outcome runctx.MCPOutcome, format string, args ...any) *coordinatorv1.MCPGatewayError {
	return &coordinatorv1.MCPGatewayError{Outcome: string(outcome), Message: string(outcome) + ": " + fmt.Sprintf(format, args...)}
}

// mcpStatusRefusal returns the refusal of a failed check whose error is a
// gRPC status: upstream_unavailable for an error of the storage, and
// connection_forbidden otherwise.
func mcpStatusRefusal(err error) *coordinatorv1.MCPGatewayError {
	message := status.Convert(err).Message()
	if transientRelayCheck(err) {
		return mcpRefusal(runctx.MCPUpstreamUnavailable, "the coordinator cannot check the attempt now: %s", message)
	}
	return mcpRefusal(runctx.MCPConnectionForbidden, "%s", message)
}

// mcpFailure returns the MCPGatewayError of err, a failed listing or call,
// with its text as it is. An error of no known outcome gets fallback.
func mcpFailure(err error, fallback runctx.MCPOutcome) *coordinatorv1.MCPGatewayError {
	out := &coordinatorv1.MCPGatewayError{Outcome: string(fallback), Message: err.Error()}
	var cerr *runctx.MCPCallError
	switch {
	case errors.As(err, &cerr):
		out.Outcome, out.RetryAfter = string(cerr.Outcome), cerr.RetryAfter
		if !cerr.RetryAt.IsZero() {
			out.RetryAfterMs = max(time.Until(cerr.RetryAt).Milliseconds(), 0)
		}
	case toolcatalog.ConnectionChanged(err):
		out.Outcome = string(runctx.MCPConnectionChanged)
	case errors.Is(err, broker.ErrReconnectRequired):
		out.Outcome = string(runctx.MCPReconnectRequired)
	}
	if out.Outcome != "" && !strings.HasPrefix(out.Message, out.Outcome+":") {
		out.Message = out.Outcome + ": " + out.Message
	}
	return out
}

// errLocalAddress refuses a dial of an address of the coordinator's host.
var errLocalAddress = errors.New("the address is a loopback or unspecified address")

// localDialKey keys the flag that DialMCPServer sets on the context of a
// request whose dial it refused.
type localDialKey struct{}

func withLocalDialGuard(ctx context.Context) (context.Context, *atomic.Bool) {
	refused := new(atomic.Bool)
	return context.WithValue(ctx, localDialKey{}, refused), refused
}

func errLocalServer(conn *connection.Connection) *coordinatorv1.MCPGatewayError {
	return mcpRefusal(runctx.MCPConnectionForbidden, "the server of connection %q has an address of the coordinator's host, which the coordinator does not dial", conn.Name)
}

// DialMCPServer opens a connection of the MCP gateway to an MCP server, for
// the steps on workers. It refuses a loopback or an unspecified address, as
// the name resolves (Spec 095 "On a Worker").
func DialMCPServer(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := net.Dialer{ControlContext: func(ctx context.Context, _, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err == nil && !ap.Addr().Unmap().IsLoopback() && !ap.Addr().Unmap().IsUnspecified() {
			return nil
		}
		if refused, ok := ctx.Value(localDialKey{}).(*atomic.Bool); ok {
			refused.Store(true)
		}
		return errLocalAddress
	}}
	return dialer.DialContext(ctx, network, addr)
}
