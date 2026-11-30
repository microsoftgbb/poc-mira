package azure

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dcasati/mira/internal/audio"
	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel"
)

func TestProbeReadyDiscardsAudioAndClosesSession(t *testing.T) {
	recorder := recordTracing(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ctx, root := otel.Tracer("test").Start(ctx, "synthetic.gateway.acceptance")
	defer root.End()
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		defer close(closed)
		_ = conn.WriteJSON(map[string]any{"type": "session.created", "session": map[string]string{"id": "synthetic-session"}})
		for {
			var message map[string]any
			if conn.ReadJSON(&message) != nil {
				return
			}
			switch message["type"] {
			case "session.update":
				_ = conn.WriteJSON(map[string]string{"type": "session.updated"})
			case "response.create":
				response := message["response"].(map[string]any)
				if !strings.Contains(response["instructions"].(string), "READY") || response["tool_choice"] != "none" {
					t.Error("probe must request only READY with tools disabled")
				}
				_ = conn.WriteJSON(map[string]string{"type": "response.output_audio.delta",
					"delta": base64.StdEncoding.EncodeToString([]byte{1, 0, 2, 0})})
				_ = conn.WriteJSON(map[string]any{"type": "response.done",
					"response": map[string]any{"output": []any{map[string]any{
						"content": []any{map[string]string{"transcript": "READY"}},
					}}},
				})
			default:
				t.Errorf("unexpected probe request type %v", message["type"])
			}
		}
	}))
	defer server.Close()
	factory := &Factory{cfg: Config{Endpoint: server.URL, Deployment: "synthetic"},
		cred: traceCredential{}, resampler: audio.LinearResampler{},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	samples, err := factory.ProbeReady(ctx)
	if err != nil || samples != 2 {
		t.Fatalf("samples=%d err=%v", samples, err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("probe did not close its isolated session")
	}
	seen := map[string]bool{}
	for _, span := range recorder.Ended() {
		seen[span.Name()] = true
		if strings.HasPrefix(span.Name(), "radio.") {
			t.Fatal("synthetic probe must never send a radio reply")
		}
	}
	if !seen["realtime.connect"] || !seen["synthetic.realtime.ready"] || !seen["realtime.filler"] {
		t.Fatal("probe did not use instrumented Realtime path")
	}
}

func TestProbeRequiresDeadlineAndHonorsCancellation(t *testing.T) {
	factory := &Factory{}
	if _, err := factory.ProbeReady(context.Background()); err == nil {
		t.Fatal("unbounded probe accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ctx, timeout := context.WithTimeout(ctx, time.Second)
	defer timeout()
	factory.cfg = Config{Endpoint: "http://127.0.0.1:1", Deployment: "synthetic"}
	factory.cred = traceCredential{}
	factory.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	start := time.Now()
	if _, err := factory.ProbeReady(ctx); err == nil {
		t.Fatal("cancelled probe succeeded")
	}
	if time.Since(start) > time.Second {
		t.Fatal("probe ignored cancellation")
	}
}

func TestProbeCancellationClosesConnectedSocket(t *testing.T) {
	for _, stage := range []string{"session.update", "response.create"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			started, closed := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				defer close(closed)
				_ = conn.WriteJSON(map[string]any{
					"type": "session.created", "session": map[string]string{"id": "synthetic"},
				})
				for {
					var message map[string]any
					if conn.ReadJSON(&message) != nil {
						return
					}
					if message["type"] == stage {
						close(started)
						_, _, _ = conn.ReadMessage()
						return
					}
					if message["type"] == "session.update" {
						_ = conn.WriteJSON(map[string]string{"type": "session.updated"})
					}
				}
			}))
			defer server.Close()
			factory := &Factory{cfg: Config{Endpoint: server.URL, Deployment: "synthetic"},
				cred: traceCredential{}, resampler: audio.LinearResampler{},
				logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			done := make(chan error, 1)
			go func() {
				_, err := factory.ProbeReady(ctx)
				done <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("probe did not reach connected stage")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled connected probe: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("connected probe did not honor cancellation")
			}
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("connected socket remained open after cancellation")
			}
		})
	}
}
