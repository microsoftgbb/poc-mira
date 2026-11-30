package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestExplicitRunAndRecordingRequiredBeforeNetwork(t *testing.T) {
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "ZELLO_") {
			t.Setenv(key, "")
		}
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
	}))
	defer server.Close()
	t.Setenv("AZURE_OPENAI_ENDPOINT", server.URL)
	t.Setenv("AZURE_OPENAI_REALTIME_DEPLOYMENT", "synthetic")
	t.Setenv("FOUNDRY_IQ_DIRECT_ENDPOINT", server.URL)
	t.Setenv("OTEL_SDK_DISABLED", "true")
	previous := otel.GetTracerProvider()
	defer otel.SetTracerProvider(previous)
	for _, args := range [][]string{nil, {"--run", "--timeout", "3m"}, {"--run"}} {
		var output bytes.Buffer
		if code := run(context.Background(), args, &output); code != 2 {
			t.Fatalf("expected configuration refusal, got %d", code)
		}
	}
	if calls.Load() != 0 {
		t.Fatal("probe performed network work without opt-in and enabled tracing")
	}
	var output bytes.Buffer
	if run(context.Background(), []string{"--run"}, &output) != 2 ||
		!strings.Contains(output.String(), "traceprobe.recording_required") {
		t.Fatal("minimal Azure/router configuration without Zello must pass configuration validation")
	}
}
