// Copyright The Dagu Authors
// SPDX-License-Identifier: GPL-3.0-or-later

package coordinator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/dagucloud/dagu/v2/internal/cmn/config"
	"github.com/dagucloud/dagu/v2/internal/connection"
	"github.com/dagucloud/dagu/v2/internal/dagrun"
	"github.com/dagucloud/dagu/v2/internal/dispatch"
	"github.com/dagucloud/dagu/v2/internal/ir"
	"github.com/dagucloud/dagu/v2/internal/persis"
	"github.com/dagucloud/dagu/v2/internal/persis/file"
	"github.com/dagucloud/dagu/v2/internal/persis/store"
	"github.com/dagucloud/dagu/v2/internal/persis/testutil"
	"github.com/dagucloud/dagu/v2/internal/runctx"
	"github.com/dagucloud/dagu/v2/internal/service/coordinator"
	runtestutil "github.com/dagucloud/dagu/v2/internal/testutil"
	coordinatorv1 "github.com/dagucloud/dagu/v2/proto/coordinator/v1"
)

// fakeMCPGateway serves catalog, and answers each call with the tool's name.
// While block is open, a call waits for it or for the end of its context.
type fakeMCPGateway struct {
	mu      sync.Mutex
	catalog connection.Catalog
	calls   []string
	block   chan struct{}
}

func (g *fakeMCPGateway) Admit(context.Context) error { return nil }

func (g *fakeMCPGateway) Attempt(step string) runctx.MCPAttempt {
	return &fakeMCPAttempt{gateway: g, step: step}
}

func (g *fakeMCPGateway) setCatalog(catalog connection.Catalog) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.catalog = catalog
}

func (g *fakeMCPGateway) sent() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.calls...)
}

type fakeMCPAttempt struct {
	gateway *fakeMCPGateway
	step    string
}

func (a *fakeMCPAttempt) Tools(context.Context, *connection.Connection) (*connection.Catalog, error) {
	a.gateway.mu.Lock()
	defer a.gateway.mu.Unlock()
	catalog := a.gateway.catalog
	return &catalog, nil
}

func (a *fakeMCPAttempt) Check(_ context.Context, _ *connection.Connection, generation int64) error {
	a.gateway.mu.Lock()
	defer a.gateway.mu.Unlock()
	if generation != a.gateway.catalog.Generation {
		return &runctx.MCPCallError{Outcome: runctx.MCPConnectionChanged, Text: "rotated"}
	}
	return nil
}

func (a *fakeMCPAttempt) Call(ctx context.Context, _ *connection.Connection, _ int64, tool string, args json.RawMessage) (*runctx.MCPResult, error) {
	a.gateway.mu.Lock()
	a.gateway.calls = append(a.gateway.calls, a.step+" "+tool+" "+string(args))
	block := a.gateway.block
	a.gateway.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, &runctx.MCPCallError{Outcome: runctx.MCPUpstreamUnavailable, Text: "canceled"}
		}
	}
	return &runctx.MCPResult{Text: "result of " + tool}, nil
}

func (a *fakeMCPAttempt) End() {}

// mcpRun is an attempt that worker-1 runs of mcp-dag in workspace ops,
// dispatched with the claim token claim-1. Its step ask names the static mcp
// connection docs and lets search run unattended, plain names none, local
// names local, whose server is on the coordinator's host, and dup names docs
// as a step and as the exit handler, which both offer search and read and
// let only read run unattended together. Its local DAG child has a step ask
// that names docs too.
type mcpRun struct {
	handler *coordinator.Handler
	gateway *fakeMCPGateway
	attempt dagrun.Attempt
	dag     *ir.DAG
	caller  *coordinatorv1.MCPCaller
	docsID  string
}

type mcpRunOptions struct {
	connectionsOff bool
	noGateway      bool
	recheck        time.Duration
}

func newMCPRun(t *testing.T, opts mcpRunOptions) *mcpRun {
	t.Helper()
	ctx := context.Background()
	stores := file.NewServerStores(&config.Config{Paths: config.PathsConfig{DataDir: t.TempDir()}})
	conns, err := stores.ConnectionStore()
	require.NoError(t, err)
	var docsID string
	for name, resource := range map[string]string{"docs": "https://docs.example.com", "local": "https://localhost:8443"} {
		conn, err := conns.Create(ctx, &connection.Connection{
			Workspace: "ops", Name: name, Provider: connection.ProviderMCP, Grant: connection.GrantStatic, Resource: resource,
		})
		require.NoError(t, err)
		if name == "docs" {
			docsID = conn.ID
		}
	}

	chat := func(name string, servers ...ir.MCPServer) ir.Step {
		return ir.Step{Name: name, ExecutorConfig: ir.ExecutorConfig{Type: ir.ExecutorTypeChat}, LLM: &ir.LLMConfig{Model: "gpt-5", MCPServers: servers}}
	}
	ops := ir.NewLabels([]string{"workspace=ops"})
	askDocs := ir.MCPServer{Connection: "docs", Unattended: []string{"search"}}
	dag := &ir.DAG{
		Name: "mcp-dag", Labels: ops,
		Steps: []ir.Step{
			chat("ask", askDocs), chat("plain"), chat("local", ir.MCPServer{Connection: "local"}),
			chat("dup", ir.MCPServer{Connection: "docs", Tools: []string{"search", "read"}, Unattended: []string{"search", "read"}}),
		},
		HandlerOn: ir.HandlerOn{Exit: new(chat("dup", ir.MCPServer{Connection: "docs", Tools: []string{"search", "read"}, Unattended: []string{"read"}}))},
		LocalDAGs: map[string]*ir.DAG{"child": {Name: "child", Labels: ops, Steps: []ir.Step{chat("ask", askDocs)}}},
	}
	now := time.Now().UTC()
	repo := runtestutil.NewFileDAGRunRepository(filepath.Join(t.TempDir(), "dag-runs"), persis.DAGRunRepositoryOptions{LatestStatusToday: true})
	attempt, err := repo.CreateAttempt(ctx, dag, now, "run-1", persis.DAGRunCreateAttemptOptions{AttemptID: "attempt-1"})
	require.NoError(t, err)
	attemptKey := ir.GenerateAttemptKey(dag.Name, "run-1", dag.Name, "run-1", attempt.ID())
	require.NoError(t, attempt.Open(ctx))
	t.Cleanup(func() { _ = attempt.Close(context.Background()) })
	run := &mcpRun{
		gateway: &fakeMCPGateway{catalog: connection.Catalog{ListedAt: now, Generation: 3, Tools: []connection.Tool{
			{Name: "search", InputSchema: json.RawMessage(`{"type":"object"}`), Hash: "h1"},
			{Name: "read", InputSchema: json.RawMessage(`{"type":"object"}`), Hash: "h2"},
			{Name: "delete", InputSchema: json.RawMessage(`{"type":"object"}`), Hash: "h3"},
		}}},
		attempt: attempt, dag: dag, docsID: docsID,
		caller: &coordinatorv1.MCPCaller{
			WorkerId: "worker-1", AttemptKey: attemptKey, AttemptId: attempt.ID(), ClaimToken: "claim-1",
			DagName: dag.Name, StepName: "ask",
		},
	}
	run.writeStep(t, ir.NodeRunning)
	leases := store.NewDAGRunLeaseStore(testutil.NewMemoryBackend().Collection(persis.CollectionDAGRunLeases))
	require.NoError(t, leases.Upsert(ctx, dispatch.DAGRunLease{
		AttemptKey: attemptKey, AttemptID: attempt.ID(), WorkerID: "worker-1",
		DAGRun: ir.DAGRunRef{Name: dag.Name, ID: "run-1"}, Root: ir.DAGRunRef{Name: dag.Name, ID: "run-1"},
		ClaimToken: "claim-1", ClaimedAt: now.UnixMilli(), LastHeartbeatAt: now.UnixMilli(),
	}))
	cfg := coordinator.HandlerConfig{
		ConnectionStore:     conns,
		ConnectionsEnabled:  !opts.connectionsOff,
		DAGRunRepository:    repo,
		DAGRunLeaseStore:    leases,
		StaleLeaseThreshold: time.Minute,
	}
	if !opts.noGateway {
		cfg.MCPGateway = run.gateway
	}
	run.handler = coordinator.NewHandler(cfg)
	if opts.recheck > 0 {
		coordinator.SetRelayRecheckIntervalForTest(run.handler, opts.recheck)
	}
	return run
}

// writeStep writes the attempt's status, running, with each step of the DAG
// at status.
func (r *mcpRun) writeStep(t *testing.T, status ir.NodeStatus) {
	t.Helper()
	var nodes []*ir.Node
	for _, step := range r.dag.Steps {
		nodes = append(nodes, &ir.Node{Step: step, Status: status})
	}
	require.NoError(t, r.attempt.Write(context.Background(), ir.DAGRunStatus{
		Name: r.dag.Name, DAGRunID: "run-1", AttemptID: r.attempt.ID(), AttemptKey: r.caller.AttemptKey,
		Status: ir.Running, Nodes: nodes,
	}))
}

// as returns the caller of the run's attempt with change applied.
func (r *mcpRun) as(change func(*coordinatorv1.MCPCaller)) *coordinatorv1.MCPCaller {
	caller := proto.Clone(r.caller).(*coordinatorv1.MCPCaller)
	if change != nil {
		change(caller)
	}
	return caller
}

func (r *mcpRun) list(t *testing.T, caller *coordinatorv1.MCPCaller, conn, cursor string) *coordinatorv1.ListMCPToolsResponse {
	t.Helper()
	resp, err := r.handler.ListMCPTools(context.Background(), &coordinatorv1.ListMCPToolsRequest{Caller: caller, Connection: conn, Cursor: cursor})
	require.NoError(t, err)
	return resp
}

func (r *mcpRun) call(t *testing.T, caller *coordinatorv1.MCPCaller, tool string) *coordinatorv1.CallMCPToolResponse {
	t.Helper()
	resp, err := r.handler.CallMCPTool(context.Background(), &coordinatorv1.CallMCPToolRequest{
		Caller: caller, Connection: "docs", ConnectionId: r.docsID, Generation: 3, Tool: tool, Arguments: []byte(`{"q":"notes"}`),
	})
	require.NoError(t, err)
	return resp
}

// A step on a worker lists the tools of its mcp connection through the
// coordinator, bound to the connection and its generation, and calls a tool
// that it lets run unattended (Spec 095 "On a Worker").
func TestMCPGatewayListAndCall(t *testing.T) {
	t.Parallel()
	r := newMCPRun(t, mcpRunOptions{})

	listed := r.list(t, r.caller, "docs", "")
	require.Nil(t, listed.GetError())
	assert.Equal(t, r.docsID, listed.GetConnectionId())
	assert.EqualValues(t, 3, listed.GetGeneration())
	assert.Empty(t, listed.GetNextCursor())
	require.Len(t, listed.GetTools(), 3)
	assert.Equal(t, "search", listed.GetTools()[0].GetName())
	assert.Equal(t, "h1", listed.GetTools()[0].GetHash())

	called := r.call(t, r.caller, "search")
	require.Nil(t, called.GetError())
	assert.Equal(t, "result of search", called.GetText())
	assert.Equal(t, []string{`ask search {"q":"notes"}`}, r.gateway.sent())

	// A call is refused, and never sent, for a tool that unattended does not
	// name, and for a connection replaced or rotated since the attempt
	// started.
	assert.Equal(t, string(runctx.MCPApprovalRequired), r.call(t, r.caller, "delete").GetError().GetOutcome())
	replaced, err := r.handler.CallMCPTool(context.Background(), &coordinatorv1.CallMCPToolRequest{
		Caller: r.caller, Connection: "docs", ConnectionId: "an-older-connection", Generation: 3, Tool: "search",
	})
	require.NoError(t, err)
	assert.Equal(t, string(runctx.MCPConnectionChanged), replaced.GetError().GetOutcome())
	r.gateway.setCatalog(connection.Catalog{Generation: 4})
	assert.Equal(t, string(runctx.MCPConnectionChanged), r.call(t, r.caller, "search").GetError().GetOutcome())
	assert.Len(t, r.gateway.sent(), 1)
}

// The coordinator refuses a listing with connection_forbidden for a caller
// without the attempt's lease or claim token, a step that does not name the
// connection, a step of a child DAG in the process of its parent, and a
// server on the coordinator's host, and while connections are off. Without
// a gateway it refuses with gateway_unavailable.
func TestMCPGatewayRefusals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		opts    mcpRunOptions
		caller  func(*coordinatorv1.MCPCaller)
		conn    string
		outcome runctx.MCPOutcome
		message string
	}{
		{name: "WrongClaimToken", caller: func(c *coordinatorv1.MCPCaller) { c.ClaimToken = "claim-2" }, outcome: runctx.MCPConnectionForbidden},
		{name: "OtherWorker", caller: func(c *coordinatorv1.MCPCaller) { c.WorkerId = "worker-2" }, outcome: runctx.MCPConnectionForbidden},
		{name: "OtherStep", caller: func(c *coordinatorv1.MCPCaller) { c.StepName = "plain" }, outcome: runctx.MCPConnectionForbidden,
			message: `does not name the connection "docs" in mcp_servers`},
		{name: "NoStep", caller: func(c *coordinatorv1.MCPCaller) { c.StepName = "missing" }, outcome: runctx.MCPConnectionForbidden,
			message: `has no step "missing"`},
		{name: "ChildInProcess", caller: func(c *coordinatorv1.MCPCaller) { c.DagName = "child" }, outcome: runctx.MCPConnectionForbidden,
			message: "worker_selector"},
		{name: "LocalServer", caller: func(c *coordinatorv1.MCPCaller) { c.StepName = "local" }, conn: "local",
			outcome: runctx.MCPConnectionForbidden, message: "is local to the host that dials it"},
		{name: "ConnectionsOff", opts: mcpRunOptions{connectionsOff: true}, outcome: runctx.MCPConnectionForbidden},
		{name: "NoGateway", opts: mcpRunOptions{noGateway: true}, outcome: runctx.MCPGatewayUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := newMCPRun(t, tt.opts)
			conn := tt.conn
			if conn == "" {
				conn = "docs"
			}
			resp := r.list(t, r.as(tt.caller), conn, "")
			require.NotNil(t, resp.GetError())
			assert.Equal(t, string(tt.outcome), resp.GetError().GetOutcome())
			assert.Contains(t, resp.GetError().GetMessage(), tt.message)
			assert.Empty(t, resp.GetTools())
			assert.Equal(t, string(tt.outcome), r.call(t, r.as(tt.caller), "search").GetError().GetOutcome())
			assert.Empty(t, r.gateway.sent())
		})
	}
}

// Steps of one name get the tools and the unattended names that all of them
// allow, since a request cannot tell which one sent it.
func TestMCPGatewayStepsOfOneName(t *testing.T) {
	t.Parallel()
	r := newMCPRun(t, mcpRunOptions{})
	dup := r.as(func(c *coordinatorv1.MCPCaller) { c.StepName = "dup" })

	assert.Nil(t, r.call(t, dup, "read").GetError())
	assert.Equal(t, string(runctx.MCPApprovalRequired), r.call(t, dup, "search").GetError().GetOutcome())
	assert.Equal(t, string(runctx.MCPToolNotOffered), r.call(t, dup, "delete").GetError().GetOutcome())
	assert.Equal(t, []string{`dup read {"q":"notes"}`}, r.gateway.sent())
}

// A catalog over the page size comes in pages of at most 4 MiB, and a
// listing whose catalog changes between its pages starts again.
func TestMCPGatewayPages(t *testing.T) {
	t.Parallel()
	r := newMCPRun(t, mcpRunOptions{})
	description := strings.Repeat("d", 60<<10)
	var tools []connection.Tool
	for i := range 160 {
		tools = append(tools, connection.Tool{Name: fmt.Sprintf("tool%d", i), Description: description, Hash: "h"})
	}
	listedAt := time.Now()
	r.gateway.setCatalog(connection.Catalog{ListedAt: listedAt, Generation: 3, Tools: tools})

	var names []string
	cursor, pages := "", 0
	for {
		resp := r.list(t, r.caller, "docs", cursor)
		require.Nil(t, resp.GetError())
		require.False(t, resp.GetRestart())
		assert.LessOrEqual(t, proto.Size(resp), 4<<20)
		for _, tool := range resp.GetTools() {
			names = append(names, tool.GetName())
		}
		pages++
		if cursor = resp.GetNextCursor(); cursor == "" {
			break
		}
	}
	require.Len(t, names, len(tools))
	assert.Equal(t, "tool159", names[159])
	assert.Equal(t, 3, pages)

	first := r.list(t, r.caller, "docs", "")
	require.NotEmpty(t, first.GetNextCursor())
	r.gateway.setCatalog(connection.Catalog{ListedAt: listedAt.Add(time.Minute), Generation: 3, Tools: tools})
	assert.True(t, r.list(t, r.caller, "docs", first.GetNextCursor()).GetRestart())
}

// A call ends with connection_forbidden when its step ends while it runs.
func TestMCPGatewayStepEndsDuringCall(t *testing.T) {
	t.Parallel()
	r := newMCPRun(t, mcpRunOptions{recheck: 20 * time.Millisecond})
	r.gateway.block = make(chan struct{})
	answered := make(chan *coordinatorv1.CallMCPToolResponse, 1)
	go func() {
		resp, _ := r.handler.CallMCPTool(context.Background(), &coordinatorv1.CallMCPToolRequest{
			Caller: r.caller, Connection: "docs", ConnectionId: r.docsID, Generation: 3, Tool: "search",
		})
		answered <- resp
	}()
	require.Eventually(t, func() bool { return len(r.gateway.sent()) == 1 }, 5*time.Second, 10*time.Millisecond)
	r.writeStep(t, ir.NodeSucceeded)

	select {
	case resp := <-answered:
		assert.Equal(t, string(runctx.MCPConnectionForbidden), resp.GetError().GetOutcome())
	case <-time.After(10 * time.Second):
		t.Fatal("the call did not end with its step")
	}
}

// A listing or a call that needs a new session while the coordinator has
// its most open gets gateway_busy; one that an open session serves does
// not.
func TestMCPGatewayBusy(t *testing.T) {
	t.Parallel()
	r := newMCPRun(t, mcpRunOptions{})
	coordinator.SetMCPSessionLimitForTest(r.handler, 1)

	require.Nil(t, r.list(t, r.caller, "docs", "").GetError())
	dup := r.as(func(c *coordinatorv1.MCPCaller) { c.StepName = "dup" })
	assert.Equal(t, string(runctx.MCPGatewayBusy), r.call(t, dup, "read").GetError().GetOutcome())
	assert.Nil(t, r.call(t, r.caller, "search").GetError())
}

// The dialer of the coordinator's MCP gateway refuses an address of its own
// host.
func TestDialMCPServerLocal(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	conn, err := coordinator.DialMCPServer(context.Background(), "tcp", listener.Addr().String())
	if conn != nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	assert.Contains(t, err.Error(), "loopback or unspecified")
}
