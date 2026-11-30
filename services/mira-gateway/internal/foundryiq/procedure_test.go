package foundryiq

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProcedureToolSelectsSourceWithoutChangingGeneralRequests(t *testing.T) {
	requests := make(chan map[string]any, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		expectedPath := "/responses"
		if body["retrieval_source"] == "curated_procedures" {
			expectedPath = "/procedures/responses"
		}
		if r.URL.Path != expectedPath {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		requests <- body
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "evidence-1", "retrieval_source": "curated_procedures", "output_text": "Qualified evidence with source and revision."})
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, ProcedureRetrievalEnabled: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner := NewToolRunner(client)
	registered := false
	for _, definition := range runner.Definitions() {
		registered = registered || definition.Name == ProcedureToolName
	}
	if !registered {
		t.Fatal("enabled procedure capability was not registered")
	}
	for _, name := range []string{ProcedureToolName, runner.ToolName()} {
		result, err := runner.Run(context.Background(), name, `{"question":"According to Northbridge, what needs checking before scheduling a job?"}`)
		if err != nil || !strings.Contains(result, "Qualified evidence") {
			t.Fatalf("result=%s error=%v", result, err)
		}
		body := <-requests
		if body["input"] != "According to Northbridge, what needs checking before scheduling a job?" {
			t.Fatalf("question changed: %v", body)
		}
		if name == ProcedureToolName {
			if body["retrieval_source"] != "curated_procedures" || len(body) != 2 {
				t.Fatalf("incorrect procedure source contract: %v", body)
			}
		} else if len(body) != 1 {
			t.Fatalf("legacy request changed: %v", body)
		}
	}
}

func TestProcedureToolsAreDefaultOffAndIsolatedFromChannels(t *testing.T) {
	client, err := NewClient(Config{DirectEndpoint: "http://router.test"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, runner := range []*ToolRunner{NewToolRunner(client), NewChannelToolRunner(client)} {
		for _, definition := range runner.Definitions() {
			if definition.Name == ProcedureToolName {
				t.Fatal("disabled procedure capability was registered")
			}
		}
		if runner.Handles(ProcedureToolName) {
			t.Fatal("disabled procedure tool available")
		}
		if _, err := runner.Run(context.Background(), ProcedureToolName, `{"question":"readiness"}`); err == nil {
			t.Fatal("disabled procedure request accepted")
		}
	}
	if _, err := client.QueryProcedure(context.Background(), "readiness"); err == nil {
		t.Fatal("disabled procedure client accepted a request")
	}
	for _, cfg := range []Config{
		{ProcedureRetrievalEnabled: true},
		{ProcedureRetrievalEnabled: true, ProjectEndpoint: "https://project.test", AgentName: "agent"},
		{ProcedureRetrievalEnabled: true, DirectEndpoint: "https://channel.test", RequireDirectAuth: true},
		{ProcedureRetrievalEnabled: true, DirectEndpoint: "https://channel.test", LinkingEnabled: true},
		{ProcedureRetrievalEnabled: true, DirectEndpoint: "https://channel.test", PersonalEnabled: true},
	} {
		if _, err := NewClient(cfg, nil); err == nil {
			t.Fatal("unsupported procedure source configuration accepted")
		}
	}
}

func TestProcedureRequestsCannotInvokeAnOldRoutersGeneralEndpoint(t *testing.T) {
	generalCalls := make(chan struct{}, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/responses", func(w http.ResponseWriter, r *http.Request) {
		generalCalls <- struct{}{}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "general-1", "output_text": "general agent response"})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, ProcedureRetrievalEnabled: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.QueryProcedure(context.Background(), "readiness"); err == nil {
		t.Fatal("old router accepted a procedure request")
	}
	select {
	case <-generalCalls:
		t.Fatal("selected procedure authority invoked the old general agent")
	default:
	}
}

func TestProcedureErrorsNeverRetryOrTruncateEvidence(t *testing.T) {
	for _, fixture := range []struct {
		name   string
		status int
		body   string
	}{
		{"unavailable", 503, `{"error":"source unavailable"}`},
		{"missing evidence", 200, `{"id":"evidence-1"}`},
		{"missing id", 200, `{"output_text":"evidence"}`},
		{"missing source", 200, `{"id":"evidence-1","output_text":"unconfirmed evidence"}`},
		{"wrong source", 200, `{"id":"evidence-1","retrieval_source":"general","output_text":"unconfirmed evidence"}`},
		{"too long", 200, `{"id":"evidence-1","retrieval_source":"curated_procedures","output_text":"qualified evidence which exceeds the limit"}`},
		{"invalid json", 200, `{`},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(fixture.status)
				_, _ = w.Write([]byte(fixture.body))
			}))
			defer server.Close()
			client, err := NewClient(Config{DirectEndpoint: server.URL, ProcedureRetrievalEnabled: true, MaxOutputChars: 20}, nil)
			if err != nil {
				t.Fatal(err)
			}
			result, err := client.QueryProcedure(context.Background(), "readiness")
			if err == nil || result.Answer != "" || calls != 1 {
				t.Fatalf("result=%v err=%v calls=%d", result, err, calls)
			}
		})
	}
}

func TestProcedureArgumentsRejectInvalidShapesBeforeHTTP(t *testing.T) {
	requests := make(chan struct{}, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- struct{}{}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "unexpected", "retrieval_source": "curated_procedures", "output_text": "unexpected request"})
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, ProcedureRetrievalEnabled: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner := NewToolRunner(client)
	for _, arguments := range []string{
		`{}`, `null`, `{"question":""}`, `{"question":42}`,
		`{"question":"readiness","source":"personal"}`,
		`{"question":"readiness"} {}`, `{"question":"readiness"} trailing`,
	} {
		if _, err := runner.Run(context.Background(), ProcedureToolName, arguments); err == nil {
			t.Fatalf("accepted invalid arguments: %s", arguments)
		}
	}
	select {
	case <-requests:
		t.Fatal("invalid procedure arguments reached the backend")
	default:
	}
}
