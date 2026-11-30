package foundryiq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/dcasati/mira/internal/tracing"
	"go.opentelemetry.io/otel/trace"
)

// TokenScope is the Entra scope used to call the Foundry hosted agent's
// Responses API endpoint.
const TokenScope = "https://ai.azure.com/.default"

type contextKey string

const (
	sessionIDContextKey       contextKey = "foundryiq.session_id"
	toolContextKey            contextKey = "foundryiq.tool"
	conversationKeyContextKey contextKey = "foundryiq.conversation_key"
)

// Config points mira at a Foundry hosted agent (operator-persona-agent)
// that answers grounded questions using its own knowledge sources.
//
// Previously mira queried Fabric IQ and Foundry IQ directly from this
// client, which required either a static Search API key + a delegated
// x-ms-query-source-authorization token (for the Fabric ontology knowledge
// source, which rejects app-only tokens by design) or falling back to a
// separate direct Fabric knowledge-base call when the Foundry agent
// couldn't forward that header. Both paths depended on a delegated user
// token that expires in ~1 hour and has no good headless-rotation story.
//
// operator-persona-agent (a Foundry hosted agent, see
// mira-operator-agent/src/operator-persona-agent/main.py) now owns all of
// that grounding logic itself: it calls kb-zavatrix via Azure AI Search MCP
// (api-key only) and reads Fabric operational data directly from OneLake,
// authenticated with its own managed identity -- no delegated token,
// anywhere, ever. mira only needs to call that hosted agent's Responses
// API with mira's existing workload identity (already granted "Foundry
// User" on the project), which is a plain app-only Entra bearer token with
// no rotation concerns.
//
// DirectEndpoint is an alternative to ProjectEndpoint/AgentName: when set,
// it points at a plain AKS-hosted agent (operator-agent-aks, the same
// agent_framework Agent code, just self-hosted instead of run through
// Foundry's Agent Service) reachable in-cluster with no auth at all (a
// ClusterIP Service, not exposed publicly). Live testing (2026-08-13)
// found the Foundry-hosted path adds a persistent ~16-20s of gateway
// overhead on top of the agent's own ~11.6s of actual work -- not present
// at all when calling operator-agent-aks directly. DirectEndpoint exists
// so mira-gateway (itself running in AKS) can skip that overhead
// entirely when both are deployed in the same cluster.
type Config struct {
	ProjectEndpoint           string
	AgentName                 string
	DirectEndpoint            string
	MaxOutputChars            int
	DirectAPIKey              string
	RequireDirectAuth         bool
	LinkingEnabled            bool
	PersonalEnabled           bool
	SourceChannel             string
	ProcedureRetrievalEnabled bool
}

func WithCallContext(ctx context.Context, sessionID, tool string) context.Context {
	ctx = context.WithValue(ctx, sessionIDContextKey, sessionID)
	return context.WithValue(ctx, toolContextKey, tool)
}

// WithConversationKey attaches a durable identity (e.g. the Zello speaker)
// to use for chaining previous_response_id across turns of the same
// real-world conversation, distinct from the session_id set by
// WithCallContext (which is the ephemeral Realtime WS session ID, used
// only for log correlation with the surrounding azure.* log lines).
//
// This distinction matters because mira's own conversation window
// (MIRA_CONVERSATION_TIMEOUT) resets the Realtime session on every expiry,
// so session_id changes far more often than the human conversation
// actually turns over. Query() prefers this key when present and falls
// back to the session_id from WithCallContext otherwise, so callers (and
// existing tests) that only call WithCallContext keep working.
func WithConversationKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, conversationKeyContextKey, key)
}

type Client struct {
	cfg    Config
	cred   azcore.TokenCredential
	client *http.Client

	// prevResponse tracks the last Foundry response ID per mira
	// conversation (keyed by the mira session_id from WithCallContext),
	// so consecutive turns in the same conversation can pass
	// previous_response_id and reuse the same Foundry hosted-agent
	// session/sandbox instead of paying full cold-start cost every turn.
	// Foundry-only: never populated or consulted on the DirectEndpoint
	// (AKS) path, since operator-agent-aks is a plain always-on process
	// with no per-call sandbox to warm up in the first place.
	//
	// Live testing (2026-08-17) confirmed this is the correct mechanism:
	// the x-agent-session-id response header looked like the obvious
	// thing to echo back, but doing so did NOT reuse the session (a
	// fresh agent_session_id came back, no latency improvement). Passing
	// the prior response's "id" as previous_response_id in the request
	// body is what actually works: same agent_session_id came back and
	// elapsed time dropped from ~35-38s (cold) to ~11.3s (warm).
	prevMu   sync.Mutex
	prevByID map[string]conversationState
}

type conversationState struct {
	responseID string
	lastUsed   time.Time
}

// prevResponseTTL bounds how long a conversation's last response ID is
// kept around for reuse. Foundry itself deprovisions idle session compute
// after 15 minutes (see hosted-agents docs); there's no point trying to
// reuse a previous_response_id past that point; the agent would just
// resume the session at that ID anyway; this is purely to keep the local
// map from growing unbounded over long gateway uptimes.
const prevResponseTTL = 15 * time.Minute

type QueryResult struct {
	Answer     string `json:"answer"`
	ResponseID string `json:"response_id,omitempty"`
	AgentName  string `json:"agent_name"`
}

type responseCreateRequest struct {
	Input              string `json:"input"`
	RetrievalSource    string `json:"retrieval_source,omitempty"`
	PreviousResponseID string `json:"previous_response_id,omitempty"`
	Sender             string `json:"sender,omitempty"`
	Mode               string `json:"mode,omitempty"`
	LinkRevision       string `json:"link_revision,omitempty"`
}

type responseCreateResponse struct {
	ID              string `json:"id"`
	RetrievalSource string `json:"retrieval_source"`
	OutputText      string `json:"output_text"`
	Output          []struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	} `json:"output"`
}

func NewClient(cfg Config, cred azcore.TokenCredential) (*Client, error) {
	cfg.ProjectEndpoint = strings.TrimRight(strings.TrimSpace(cfg.ProjectEndpoint), "/")
	cfg.AgentName = strings.TrimSpace(cfg.AgentName)
	cfg.DirectEndpoint = strings.TrimRight(strings.TrimSpace(cfg.DirectEndpoint), "/")
	if cfg.MaxOutputChars <= 0 {
		cfg.MaxOutputChars = 6000
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	httpClient := http.DefaultClient
	if cfg.DirectAPIKey != "" {
		httpClient = &http.Client{
			Timeout: 130 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return errors.New("authenticated direct endpoint redirects are disabled")
			},
		}
	}
	return &Client{cfg: cfg, cred: cred, client: httpClient, prevByID: make(map[string]conversationState)}, nil
}

func (c Config) Enabled() bool {
	return strings.TrimSpace(c.ProjectEndpoint) != "" || strings.TrimSpace(c.AgentName) != "" || strings.TrimSpace(c.DirectEndpoint) != ""
}

func (c Config) Validate() error {
	if c.ProcedureRetrievalEnabled && (strings.TrimSpace(c.DirectEndpoint) == "" || c.RequireDirectAuth || c.LinkingEnabled || c.PersonalEnabled) {
		return errors.New("procedure retrieval requires the direct operator router, not hosted or IQ channel mode")
	}
	if (c.LinkingEnabled || c.PersonalEnabled) && (!c.RequireDirectAuth || c.SourceChannel == "" || strings.ContainsAny(c.SourceChannel, "\r\n")) {
		return errors.New("account linking requires an authenticated IQ source/channel")
	}
	if c.PersonalEnabled && !c.LinkingEnabled {
		return errors.New("personal requests require account linking")
	}
	if c.RequireDirectAuth || c.DirectAPIKey != "" {
		if !regexp.MustCompile(`^[A-Za-z0-9_-]{43,128}$`).MatchString(c.DirectAPIKey) {
			return errors.New("FOUNDRY_IQ_DIRECT_API_KEY must be a 43-128 character service credential")
		}
		u, err := url.Parse(c.DirectEndpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("authenticated direct endpoint must be an absolute URL without credentials, query or fragment")
		}
		ip := net.ParseIP(u.Hostname())
		loopback := u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
		if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
			return errors.New("authenticated direct endpoint requires HTTPS (HTTP loopback is allowed for tests)")
		}
	}
	if !c.Enabled() {
		return nil
	}
	var errs []error
	if strings.TrimSpace(c.DirectEndpoint) != "" {
		if !strings.HasPrefix(c.DirectEndpoint, "http://") && !strings.HasPrefix(c.DirectEndpoint, "https://") {
			errs = append(errs, errors.New("FOUNDRY_IQ_DIRECT_ENDPOINT must use http:// or https://"))
		}
		return errors.Join(errs...)
	}
	if strings.TrimSpace(c.ProjectEndpoint) == "" {
		errs = append(errs, errors.New("FOUNDRY_PROJECT_ENDPOINT is required when Foundry IQ is enabled"))
	}
	if strings.TrimSpace(c.AgentName) == "" {
		errs = append(errs, errors.New("FOUNDRY_IQ_AGENT_NAME is required when Foundry IQ is enabled"))
	}
	if c.ProjectEndpoint != "" && !strings.HasPrefix(c.ProjectEndpoint, "https://") {
		errs = append(errs, errors.New("FOUNDRY_PROJECT_ENDPOINT must use https://"))
	}
	return errors.Join(errs...)
}

// Query asks the operator agent (either the Foundry-hosted
// operator-persona-agent, or -- when DirectEndpoint is set -- the
// self-hosted operator-agent-aks reachable in-cluster) a question and
// returns its grounded, persona-styled answer. The agent decides
// internally which of its own knowledge sources (radio manuals vs. Fabric
// operational data) to use; mira does not need to route or rewrite the
// question itself.
//
// On the Foundry path, Query chains previous_response_id across turns of
// the same real-world conversation so Foundry reuses the same
// hosted-agent session/sandbox instead of cold-starting a new one on
// every turn. It's keyed by WithConversationKey when the caller set one
// (mira sets this to the Zello speaker, since that's durable across
// mira's own MIRA_CONVERSATION_TIMEOUT resets -- see that function's doc
// comment for why the session_id from WithCallContext is NOT durable
// enough for this), falling back to the WithCallContext session_id
// otherwise (e.g. existing tests that only set that). The DirectEndpoint
// (AKS) path never sets or reads previous_response_id -- operator-agent-aks
// has no per-call sandbox to warm up, and its request body is left exactly
// as before.
func (c *Client) Query(ctx context.Context, question string) (QueryResult, error) {
	return c.query(ctx, question, "")
}

// QueryProcedure selects static reference evidence, never the general agent's live or personal sources.
func (c *Client) QueryProcedure(ctx context.Context, question string) (QueryResult, error) {
	if !c.cfg.ProcedureRetrievalEnabled {
		return QueryResult{}, errors.New("procedure retrieval is not enabled")
	}
	return c.query(ctx, question, "curated_procedures")
}

func (c *Client) query(ctx context.Context, question, retrievalSource string) (result QueryResult, resultErr error) {
	name := "router.query"
	if retrievalSource != "" {
		name = "router.procedure"
	}
	ctx, span := tracing.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
	defer func() { tracing.Finish(span, resultErr) }()
	question = strings.TrimSpace(question)
	if question == "" {
		return QueryResult{}, errors.New("question is required")
	}

	direct := c.cfg.DirectEndpoint != ""

	convID := contextString(ctx, conversationKeyContextKey)
	if convID == "" {
		convID = contextString(ctx, sessionIDContextKey)
	}
	var previousResponseID string
	if !direct && convID != "" {
		previousResponseID = c.lookupPreviousResponseID(convID)
	}

	requestBody := responseCreateRequest{Input: question, PreviousResponseID: previousResponseID, RetrievalSource: retrievalSource}
	if c.cfg.PersonalEnabled {
		speaker := senderFromContext(ctx)
		if err := validSender(speaker); err != nil {
			return QueryResult{}, err
		}
		requestBody.Sender = speaker
		requestBody.Mode = "personal"
		revision, _ := ctx.Value(revisionKey{}).(string)
		if !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(revision) {
			return QueryResult{}, errors.New("personal request requires the authorized turn's link revision")
		}
		requestBody.LinkRevision = revision
	}
	body, err := json.Marshal(requestBody)
	if err != nil {
		return QueryResult{}, err
	}

	var endpoint, agentLabel string
	if direct {
		endpoint = c.cfg.DirectEndpoint + "/responses"
		agentLabel = "operator-agent-aks"
		if retrievalSource != "" {
			endpoint = c.cfg.DirectEndpoint + "/procedures/responses"
			agentLabel = "operator-procedures"
		}
		if c.cfg.RequireDirectAuth {
			agentLabel = "iq-channel"
		}
	} else {
		endpoint = fmt.Sprintf("%s/agents/%s/endpoint/protocols/openai/responses?api-version=v1", c.cfg.ProjectEndpoint, c.cfg.AgentName)
		agentLabel = c.cfg.AgentName
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return QueryResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if direct && c.cfg.DirectAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.DirectAPIKey)
	}
	if c.cfg.PersonalEnabled {
		req.Header.Set("X-IQ-Channel", c.cfg.SourceChannel)
	}
	if !direct {
		// operator-agent-aks is a plain ClusterIP Service with no auth of
		// its own (not exposed publicly); the Foundry-hosted path still
		// needs a bearer token scoped for its Responses API.
		token, err := c.cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{TokenScope}})
		if err != nil {
			return QueryResult{}, err
		}
		req.Header.Set("Authorization", "Bearer "+token.Token)
	}

	start := time.Now()
	logQuery(ctx, slog.LevelInfo, "foundry_iq.query_started",
		"agent_name", agentLabel,
		"http_endpoint", endpoint,
		"direct", direct,
		"previous_response_id", previousResponseID,
	)
	tracing.Inject(ctx, req.Header)
	resp, err := c.client.Do(req)
	if err != nil {
		logQuery(ctx, slog.LevelWarn, "foundry_iq.query_failed",
			"agent_name", agentLabel,
			"elapsed_ms", time.Since(start).Milliseconds(),
			"error", err.Error(),
		)
		return QueryResult{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return QueryResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if retrievalSource != "" {
			return QueryResult{}, fmt.Errorf("procedure retrieval failed: status=%d", resp.StatusCode)
		}
		if c.cfg.RequireDirectAuth {
			return QueryResult{}, fmt.Errorf("IQ channel query failed: status=%d", resp.StatusCode)
		}
		logQuery(ctx, slog.LevelWarn, "foundry_iq.query_failed",
			"agent_name", agentLabel,
			"foundry_request_id", resp.Header.Get("x-request-id"),
			"http_status", resp.StatusCode,
			"elapsed_ms", time.Since(start).Milliseconds(),
		)
		return QueryResult{}, fmt.Errorf("Foundry IQ query failed: status=%d request_id=%s body=%s", resp.StatusCode, resp.Header.Get("x-request-id"), strings.TrimSpace(string(data)))
	}
	var parsed responseCreateResponse
	if err := json.Unmarshal(data, &parsed); err != nil {
		return QueryResult{}, err
	}
	answer := strings.TrimSpace(parsed.OutputText)
	if answer == "" {
		answer = extractOutputText(parsed)
	}
	if retrievalSource != "" {
		if parsed.RetrievalSource != retrievalSource || answer == "" || parsed.ID == "" {
			return QueryResult{}, errors.New("procedure retrieval returned an incomplete response")
		}
		// Never truncate a section's qualifications or its source/version citations.
		if len(answer) > c.cfg.MaxOutputChars {
			return QueryResult{}, errors.New("procedure evidence exceeds the configured output limit")
		}
	}
	if c.cfg.RequireDirectAuth && (answer == "" || parsed.ID == "") {
		return QueryResult{}, errors.New("IQ channel returned an incomplete response")
	}
	if c.cfg.RequireDirectAuth && len([]rune(answer)) > c.cfg.MaxOutputChars {
		return QueryResult{}, errors.New("IQ channel response exceeds the configured output limit")
	}
	if !c.cfg.RequireDirectAuth && c.cfg.MaxOutputChars > 0 && len(answer) > c.cfg.MaxOutputChars {
		answer = answer[:c.cfg.MaxOutputChars] + "..."
	}
	logQuery(ctx, slog.LevelInfo, "foundry_iq.query_finished",
		"agent_name", agentLabel,
		"foundry_request_id", resp.Header.Get("x-request-id"),
		"http_status", resp.StatusCode,
		"elapsed_ms", time.Since(start).Milliseconds(),
		"warm_start", previousResponseID != "",
	)
	if !direct && convID != "" && parsed.ID != "" {
		c.storePreviousResponseID(convID, parsed.ID)
	}
	return QueryResult{Answer: answer, ResponseID: parsed.ID, AgentName: agentLabel}, nil
}

// lookupPreviousResponseID returns the last Foundry response ID recorded
// for this mira conversation, if any, and prunes entries past
// prevResponseTTL while it holds the lock. Foundry-only: callers must not
// invoke this on the DirectEndpoint (AKS) path.
func (c *Client) lookupPreviousResponseID(convID string) string {
	c.prevMu.Lock()
	defer c.prevMu.Unlock()
	now := time.Now()
	for id, state := range c.prevByID {
		if now.Sub(state.lastUsed) > prevResponseTTL {
			delete(c.prevByID, id)
		}
	}
	state, ok := c.prevByID[convID]
	if !ok {
		return ""
	}
	return state.responseID
}

// storePreviousResponseID records the Foundry response ID to chain from on
// the next turn of this mira conversation. Foundry-only: callers must not
// invoke this on the DirectEndpoint (AKS) path.
func (c *Client) storePreviousResponseID(convID, responseID string) {
	c.prevMu.Lock()
	defer c.prevMu.Unlock()
	c.prevByID[convID] = conversationState{responseID: responseID, lastUsed: time.Now()}
}

func extractOutputText(resp responseCreateResponse) string {
	var out strings.Builder
	for _, item := range resp.Output {
		for _, content := range item.Content {
			out.WriteString(content.Text)
		}
	}
	return strings.TrimSpace(out.String())
}

func logQuery(ctx context.Context, level slog.Level, message string, args ...any) {
	base := []any{
		"session_id", contextString(ctx, sessionIDContextKey),
		"tool", contextString(ctx, toolContextKey),
	}
	slog.Log(ctx, level, message, append(base, args...)...)
}

func contextString(ctx context.Context, key contextKey) string {
	value, _ := ctx.Value(key).(string)
	return value
}

// TimeoutContext bounds a single query_foundry_iq_manuals tool call, which
// is now a single HTTP request to the operator-persona-agent hosted agent.
// That hosted agent may itself invoke one grounding tool (kb-zavatrix or
// the Fabric operator-matrix-agent Data Agent) before replying; observed
// end-to-end latency for that has ranged from a few seconds up to ~40s.
// 100s leaves comfortable headroom without making a live radio caller
// wait an excessive amount if the hosted agent or one of its tools is slow.
func TimeoutContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, 100*time.Second)
}
