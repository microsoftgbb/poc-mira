package azure

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/dcasati/mira/internal/audio"
	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/foundryiq"
	"github.com/dcasati/mira/internal/metrics"
	"github.com/dcasati/mira/internal/wakeword"
	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type traceCredential struct{}

func (traceCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "secret-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

type traceDetector struct{}

func (traceDetector) Detect(context.Context, []int16, int) (wakeword.Result, error) {
	return wakeword.Result{Activated: true}, nil
}
func (traceDetector) Ready() bool  { return true }
func (traceDetector) Close() error { return nil }

type traceTransmitter struct{}

func (traceTransmitter) TransmitPCM(context.Context, []int16, int) error { return nil }
func (traceTransmitter) TransmitText(context.Context, string) error      { return nil }

func recordTracing(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	old := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(old)
	})
	return recorder
}

func TestRealtimeConnectionAndIndependentTurnLinks(t *testing.T) {
	recorder := recordTracing(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	handshake := make(chan trace.SpanContext, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		incoming := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(r.Header))
		handshake <- trace.SpanContextFromContext(incoming)
		if r.Header.Get("Authorization") != "Bearer secret-token" ||
			r.URL.Query().Get("secret-query") != "secret-value" || r.Header.Get("baggage") != "" {
			t.Error("handshake auth/query changed or baggage leaked")
		}
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(map[string]any{"type": "session.created", "session": map[string]string{"id": "secret-session-id"}})
		for {
			var message map[string]any
			if err := conn.ReadJSON(&message); err != nil {
				return
			}
			switch message["type"] {
			case "session.update":
				_ = conn.WriteJSON(map[string]string{"type": "session.updated"})
			case "input_audio_buffer.clear":
				_ = conn.WriteJSON(map[string]string{"type": "input_audio_buffer.cleared"})
			case "input_audio_buffer.commit":
				_ = conn.WriteJSON(map[string]string{"type": "input_audio_buffer.committed"})
			case "response.create":
				_ = conn.WriteJSON(map[string]string{
					"type": "response.output_audio.delta", "delta": base64.StdEncoding.EncodeToString([]byte{1, 0, 2, 0}),
				})
				_ = conn.WriteJSON(map[string]string{"type": "response.output_text.delta", "delta": "secret-transcript"})
				_ = conn.WriteJSON(map[string]any{"type": "response.done", "response": map[string]string{"id": "secret-response-id"}})
			}
		}
	}))
	defer server.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	factory := &Factory{
		cfg:  Config{Endpoint: server.URL + "/secret-path?secret-query=secret-value", Deployment: "secret-deployment"},
		cred: traceCredential{}, resampler: audio.LinearResampler{}, logger: logger,
	}
	manager := conversation.NewManager(time.Minute, "bot", "operator", traceDetector{},
		audio.LinearResampler{}, factory, traceTransmitter{}, logger, &metrics.Metrics{})
	defer manager.End(context.Background(), "test")
	for range 2 {
		if err := manager.HandleTransmission(ctx, conversation.Transmission{
			Speaker: "secret-user", Channel: "secret-channel", PCM: []int16{1, 2, 3}, SampleRate: 16000,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := manager.HandleTextMessage(ctx, conversation.TextMessage{
		Speaker: "secret-user", Text: "secret-prompt",
	}); err != nil {
		t.Fatal(err)
	}
	connection := <-handshake
	if !connection.IsValid() {
		t.Fatal("missing W3C handshake context")
	}
	turns, connections, replies := 0, 0, 0
	traceIDs := map[trace.TraceID]bool{}
	ended := recorder.Ended()
	for _, span := range ended {
		switch span.Name() {
		case "realtime.connect":
			connections++
			if span.Parent().IsValid() || span.SpanContext().SpanID() != connection.SpanID() {
				t.Fatal("connection should be a finite independent handshake")
			}
		case "radio.turn.audio", "radio.turn.text":
			turns++
			traceIDs[span.SpanContext().TraceID()] = true
			if span.Parent().IsValid() || len(span.Links()) != 1 ||
				span.Links()[0].SpanContext.SpanID() != connection.SpanID() {
				t.Fatal("turn is not an independent root linked to its persistent connection")
			}
		case "realtime.audio":
			events := map[string]bool{}
			for _, event := range span.Events() {
				events[event.Name] = true
			}
			for _, name := range []string{"audio.prepared", "realtime.response.requested", "realtime.first_audio", "realtime.response.completed"} {
				if !events[name] {
					t.Errorf("missing event %s", name)
				}
			}
		case "radio.reply.audio", "radio.reply.text":
			replies++
			if !span.Parent().IsValid() {
				t.Fatal("reply detached from turn")
			}
		}
		data, _ := json.Marshal(tracetest.SpanStubFromReadOnlySpan(span))
		if strings.Contains(string(data), "secret-") || strings.Contains(string(data), server.URL) {
			t.Fatal("content, identifier, endpoint or credential captured")
		}
	}
	if turns != 3 || len(traceIDs) != 3 || connections != 1 || replies != 3 {
		t.Fatalf("turns=%d distinct=%d connections=%d replies=%d", turns, len(traceIDs), connections, replies)
	}
}

func TestLookupGoroutinePreservesTurnAndToolParent(t *testing.T) {
	recorder := recordTracing(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, turn := otel.Tracer("test").Start(ctx, "radio.turn.audio")
	defer turn.End()
	incoming := make(chan trace.SpanContext, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		extracted := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(r.Header))
		incoming <- trace.SpanContextFromContext(extracted)
		_, _ = w.Write([]byte(`{"id":"secret-result","retrieval_source":"curated_procedures","output_text":"secret-evidence"}`))
	}))
	defer backend.Close()
	client, err := foundryiq.NewClient(foundryiq.Config{DirectEndpoint: backend.URL, ProcedureRetrievalEnabled: true}, nil)
	if err != nil {
		t.Fatal(err)
	}

	session, _ := lookupTestSession(t, ctx, foundryiq.NewToolRunner(client))
	err = session.runAudioFunctionsAndRespond(ctx, []functionCall{{
		Name: foundryiq.ProcedureToolName, CallID: "secret-call", Arguments: `{"question":"secret-question"}`,
	}}, conversation.ToolInterims{Audio: func(context.Context, []int16, int) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	propagated := <-incoming
	var tool, router sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		switch span.Name() {
		case "realtime.tool":
			tool = span
		case "router.procedure":
			router = span
		}
	}
	if tool == nil || router == nil ||
		tool.Parent().SpanID() != turn.SpanContext().SpanID() ||
		router.Parent().SpanID() != tool.SpanContext().SpanID() ||
		propagated.SpanID() != router.SpanContext().SpanID() ||
		propagated.TraceID() != turn.SpanContext().TraceID() {
		t.Fatal("lookup goroutine lost the current turn/tool context")
	}
}

func TestRealtimeFailuresHaveOnlySafeStatus(t *testing.T) {
	recorder := recordTracing(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	session, _ := lookupTestSession(t, ctx, nil)
	var failure realtimeEvent
	if err := json.Unmarshal([]byte(`{"type":"error","error":{"message":"secret-prompt https://host?secret-token=1"}}`), &failure); err != nil {
		t.Fatal(err)
	}
	session.events <- failure
	if _, err := session.AskText(ctx, "secret-transcript"); err == nil {
		t.Fatal("expected realtime failure")
	}
	if _, err := session.executeFunction(ctx, functionCall{Name: "secret-tool-name", Arguments: "secret-arguments"}, nil); err == nil {
		t.Fatal("expected tool failure")
	}
	_, span := otel.Tracer("test").Start(ctx, "realtime.audio")
	recordResponseCompletion(span, json.RawMessage(`{"status":"failed","status_details":{"error":"secret-body"}}`))
	span.End()
	for _, ended := range recorder.Ended() {
		if ended.Status().Code != codes.Error {
			t.Fatal("missing failure status")
		}
		data, _ := json.Marshal(tracetest.SpanStubFromReadOnlySpan(ended))
		if strings.Contains(string(data), "secret-") {
			t.Fatal("upstream content leaked through error status/event")
		}
	}
}
