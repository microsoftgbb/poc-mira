package foundryiq

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestRouterTracePropagationAndPrivacy(t *testing.T) {
	old := otel.GetTracerProvider()
	defer otel.SetTracerProvider(old)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	otel.SetTracerProvider(provider)
	ctx, parent := provider.Tracer("test").Start(context.Background(), "radio.turn.audio")
	defer parent.End()
	member, _ := baggage.NewMember("user", "secret-user")
	bag, _ := baggage.New(member)
	ctx = baggage.ContextWithBaggage(ctx, bag)
	propagated := make(chan trace.SpanContext, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		incoming := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(r.Header))
		propagated <- trace.SpanContextFromContext(incoming)
		if r.Header.Get("baggage") != "" {
			t.Error("baggage reached router")
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "secret-question") {
			t.Error("request payload changed")
		}
		w.Header().Set("X-Request-ID", "secret-response-header")
		if strings.Contains(r.URL.Path, "failure") {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("secret-error-body"))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id": "secret-response-id", "output_text": "secret-answer",
			"retrieval_source": "curated_procedures",
		})
	}))
	defer server.Close()
	for _, mode := range []string{"query", "procedure", "failure"} {
		client, err := NewClient(Config{
			DirectEndpoint: server.URL + "/secret-url/" + mode, ProcedureRetrievalEnabled: true,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var queryErr error
		if mode == "procedure" {
			_, queryErr = client.QueryProcedure(ctx, "secret-question")
		} else {
			_, queryErr = client.Query(ctx, "secret-question")
		}
		if (queryErr != nil) != (mode == "failure") {
			t.Fatalf("unexpected query result: %v", queryErr)
		}
		incoming := <-propagated
		spans := recorder.Ended()
		got := spans[len(spans)-1]
		if got.Parent().SpanID() != parent.SpanContext().SpanID() ||
			incoming.SpanID() != got.SpanContext().SpanID() ||
			incoming.TraceID() != parent.SpanContext().TraceID() ||
			got.SpanKind() != trace.SpanKindClient {
			t.Fatal("router request lost per-turn parenting")
		}
		if mode == "failure" && got.Status().Code != codes.Error {
			t.Fatal("router failure did not set error status")
		}
		data, err := json.Marshal(tracetest.SpanStubFromReadOnlySpan(got))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), "secret-") || strings.Contains(string(data), server.URL) {
			t.Fatalf("request content escaped into exported span: %s", data)
		}
	}
}

func TestAuthenticatedRouterTraceDoesNotCaptureHeaders(t *testing.T) {
	old := otel.GetTracerProvider()
	defer otel.SetTracerProvider(old)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	otel.SetTracerProvider(provider)
	key := strings.Repeat("s", 43)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+key || r.Header.Get("traceparent") == "" {
			t.Error("auth or trace propagation missing")
		}
		_, _ = w.Write([]byte(`{"id":"opaque","output_text":"answer"}`))
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, DirectAPIKey: key, RequireDirectAuth: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Query(context.Background(), "question"); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(tracetest.SpanStubFromReadOnlySpan(recorder.Ended()[0]))
	if strings.Contains(string(data), key) || strings.Contains(string(data), "Authorization") {
		t.Fatal("credential/header exported")
	}
}
