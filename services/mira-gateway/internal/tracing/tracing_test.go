package tracing

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func cleanEnvironment(t *testing.T) {
	t.Helper()
	for _, variable := range os.Environ() {
		key, _, _ := strings.Cut(variable, "=")
		if strings.HasPrefix(key, "OTEL_") {
			t.Setenv(key, "")
		}
	}
	oldProvider, oldHandler, oldPropagator := otel.GetTracerProvider(), otel.GetErrorHandler(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(oldProvider)
		otel.SetErrorHandler(oldHandler)
		otel.SetTextMapPropagator(oldPropagator)
	})
}

func TestLinkKeepsOnlyIDsAndFlags(t *testing.T) {
	state, err := trace.ParseTraceState("tenant=secret-identity")
	if err != nil {
		t.Fatal(err)
	}
	connection := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2},
		TraceFlags: trace.FlagsSampled, TraceState: state, Remote: true,
	})
	link := Link(connection)
	if link.SpanContext.TraceID() != connection.TraceID() ||
		link.SpanContext.SpanID() != connection.SpanID() ||
		link.SpanContext.TraceFlags() != connection.TraceFlags() {
		t.Fatal("link lost correlation IDs or flags")
	}
	if link.SpanContext.TraceState().Len() != 0 || link.SpanContext.IsRemote() || len(link.Attributes) != 0 {
		t.Fatal("link included data other than correlation IDs and flags")
	}
}

func TestDefaultOffAndExplicitDisable(t *testing.T) {
	for _, disabled := range []string{"", "true"} {
		t.Run(disabled, func(t *testing.T) {
			cleanEnvironment(t)
			t.Setenv("OTEL_SDK_DISABLED", disabled)
			if disabled != "" {
				t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "not-a-valid-endpoint")
			}
			shutdown, err := Setup(context.Background(), slog.Default())
			if err != nil {
				t.Fatal(err)
			}
			defer shutdown()
			ctx, span := Start(context.Background(), "test")
			defer span.End()
			headers := http.Header{}
			Inject(ctx, headers)
			if span.IsRecording() || len(headers) != 0 {
				t.Fatal("disabled tracing recorded or propagated")
			}
		})
	}
}

func TestInvalidConfigurationIsVisibleAndSanitized(t *testing.T) {
	for key, value := range map[string]string{
		"OTEL_SDK_DISABLED":                  "secret-invalid",
		"OTEL_TRACES_EXPORTER":               "secret-invalid",
		"OTEL_EXPORTER_OTLP_ENDPOINT":        "http://user:secret@localhost/?secret=1",
		"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "secret-invalid",
		"OTEL_EXPORTER_OTLP_TIMEOUT":         "secret-invalid",
		"OTEL_TRACES_SAMPLER":                "secret-invalid",
		"OTEL_RESOURCE_ATTRIBUTES":           "user.id=secret",
		"OTEL_PROPAGATORS":                   "tracecontext,baggage",
		"OTEL_EXPORTER_OTLP_HEADERS":         "secret",
		"OTEL_EXPORTER_OTLP_CERTIFICATE":     "secret",
		"OTEL_EXPORTER_OTLP_COMPRESSION":     "secret",
	} {
		t.Run(key, func(t *testing.T) {
			cleanEnvironment(t)
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
			t.Setenv(key, value)
			_, err := Setup(context.Background(), slog.Default())
			if err == nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("expected safe startup error, got %v", err)
			}
		})
	}
}

func TestSamplerValidation(t *testing.T) {
	cleanEnvironment(t)
	t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_traceidratio")
	for _, value := range []string{"NaN", "Inf", "-0.1", "1.1", ""} {
		t.Setenv("OTEL_TRACES_SAMPLER_ARG", value)
		if _, err := configuredSampler(); err == nil {
			t.Fatalf("accepted ratio %q", value)
		}
	}
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.1")
	if _, err := configuredSampler(); err != nil {
		t.Fatal(err)
	}
}

func TestPropagationAndErrorsNeverIncludeContent(t *testing.T) {
	cleanEnvironment(t)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	otel.SetTracerProvider(provider)
	member, _ := baggage.NewMember("user", "secret-user")
	bag, _ := baggage.New(member)
	ctx := baggage.ContextWithBaggage(context.Background(), bag)
	ctx, span := Start(ctx, "safe.operation")
	headers := http.Header{"Authorization": {"Bearer secret-token"}}
	Inject(ctx, headers)
	extracted := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(headers))
	if trace.SpanContextFromContext(extracted).TraceID() != span.SpanContext().TraceID() {
		t.Fatal("trace context not propagated")
	}
	if headers.Get("baggage") != "" || headers.Get("Authorization") != "Bearer secret-token" {
		t.Fatal("baggage propagated or authentication altered")
	}
	Finish(span, errors.New("secret-user prompt https://host?token=secret-token"))
	ended := recorder.Ended()
	if len(ended) != 1 || ended[0].Status().Code != codes.Error ||
		ended[0].Status().Description != "operation failed" || len(ended[0].Events()) != 0 ||
		len(ended[0].Attributes()) != 0 {
		t.Fatal("unsafe span data")
	}
}

func TestOTLPHTTPExportPathAndMinimalResource(t *testing.T) {
	for _, specific := range []bool{false, true} {
		t.Run(map[bool]string{false: "base", true: "traces"}[specific], func(t *testing.T) {
			cleanEnvironment(t)
			requests := make(chan *collector.ExportTraceServiceRequest, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				want := "/collector/v1/traces"
				if specific {
					want = "/custom-traces"
				}
				if r.URL.Path != want || r.Header.Get("Content-Type") != "application/x-protobuf" {
					t.Error("incorrect OTLP request path or encoding")
				}
				data, _ := io.ReadAll(r.Body)
				message := &collector.ExportTraceServiceRequest{}
				if err := proto.Unmarshal(data, message); err != nil {
					t.Error(err)
				}
				requests <- message
				w.Header().Set("Content-Type", "application/x-protobuf")
			}))
			defer server.Close()
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL+"/collector")
			if specific {
				t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", server.URL+"/custom-traces")
			}
			t.Setenv("OTEL_SERVICE_NAME", "mira-gateway")
			t.Setenv("OTEL_LOGS_EXPORTER", "none")
			t.Setenv("OTEL_METRICS_EXPORTER", "none")
			shutdown, err := Setup(context.Background(), slog.Default())
			if err != nil {
				t.Fatal(err)
			}
			_, span := Start(context.Background(), "radio.turn.audio")
			span.End()
			shutdown()
			shutdown() // Idempotent, including main's deferred shutdown.
			select {
			case message := <-requests:
				if len(message.ResourceSpans) != 1 {
					t.Fatal("missing resource")
				}
				attrs := message.ResourceSpans[0].Resource.Attributes
				if len(attrs) != 1 || attrs[0].Key != "service.name" || attrs[0].Value.GetStringValue() != "mira-gateway" {
					t.Fatal("unexpected resource attributes (host/process/user detectors must stay off)")
				}
			case <-time.After(time.Second):
				t.Fatal("no OTLP request received")
			}
		})
	}
}

func TestUnavailableExporterDoesNotBlockSpansOrShutdown(t *testing.T) {
	cleanEnvironment(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}))
	defer server.Close()
	defer close(release)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_TIMEOUT", "10000")
	var logs bytes.Buffer
	shutdown, err := Setup(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown()
	for range 128 {
		_, span := Start(context.Background(), "test.fill")
		span.End()
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("exporter did not start")
	}
	start := time.Now()
	for range 10000 {
		_, span := Start(context.Background(), "test.queue_overflow")
		span.End()
	}
	if time.Since(start) > time.Second {
		t.Fatal("ending spans blocked behind stalled exporter")
	}
	start = time.Now()
	shutdown()
	if time.Since(start) > 4*time.Second {
		t.Fatal("shutdown exceeded fixed deadline")
	}
}

func certificateFile(t *testing.T, contents []byte) string {
	t.Helper()
	file, err := os.CreateTemp(".", "otel-test-ca-*.pem")
	if err != nil {
		t.Fatal("could not create test CA fixture")
	}
	t.Cleanup(func() { _ = os.Remove(file.Name()) })
	if _, err := file.Write(contents); err != nil {
		_ = file.Close()
		t.Fatal("could not write test CA fixture")
	}
	if err := file.Close(); err != nil {
		t.Fatal("could not close test CA fixture")
	}
	return file.Name()
}

func TestHTTPSCollectorUsesPrivateCAAndBearer(t *testing.T) {
	for _, signalSpecific := range []bool{false, true} {
		t.Run(map[bool]string{false: "general", true: "signal-specific"}[signalSpecific], func(t *testing.T) {
			cleanEnvironment(t)
			received := make(chan []byte, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-only-collector-credential" {
					t.Error("collector bearer header not preserved by SDK parsing")
				}
				if r.TLS == nil || r.URL.Path != "/v1/traces" {
					t.Error("expected HTTPS OTLP request")
				}
				data, _ := io.ReadAll(r.Body)
				received <- data
				w.Header().Set("Content-Type", "application/x-protobuf")
			}))
			defer server.Close()
			ca := certificateFile(t, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
			prefix := "OTEL_EXPORTER_OTLP_"
			if signalSpecific {
				prefix = "OTEL_EXPORTER_OTLP_TRACES_"
				// Valid but incorrect general headers must be overridden.
				t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20wrong-test-credential")
			}
			t.Setenv(prefix+"CERTIFICATE", ca)
			t.Setenv(prefix+"HEADERS", "Authorization=Bearer test-only-collector-credential")
			shutdown, err := Setup(context.Background(), slog.Default())
			if err != nil {
				t.Fatalf("HTTPS collector setup failed: %v", err)
			}
			_, span := Start(context.Background(), "radio.turn.audio")
			span.End()
			shutdown()
			select {
			case data := <-received:
				if bytes.Contains(data, []byte("test-only-collector-credential")) ||
					bytes.Contains(data, []byte(ca)) || bytes.Contains(data, []byte("Authorization")) {
					t.Fatal("collector credential or CA path included in trace payload")
				}
			case <-time.After(time.Second):
				t.Fatal("private CA authenticated export did not arrive")
			}
		})
	}
}

func TestCollectorTrustAndRedirectsFailClosed(t *testing.T) {
	for _, trusted := range []bool{false, true} {
		t.Run(map[bool]string{false: "untrusted", true: "trusted-redirect"}[trusted], func(t *testing.T) {
			cleanEnvironment(t)
			redirected := make(chan struct{}, 1)
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected <- struct{}{}
			}))
			defer target.Close()
			arrived := make(chan struct{}, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrived <- struct{}{}
				http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			server.Config.ErrorLog = slog.NewLogLogger(slog.NewTextHandler(io.Discard, nil), slog.LevelError)
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
			t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20test-only-collector-credential")
			if trusted {
				t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", certificateFile(t,
					pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})))
			}
			shutdown, err := Setup(context.Background(), slog.Default())
			if err != nil {
				t.Fatal(err)
			}
			_, span := Start(context.Background(), "radio.turn.audio")
			span.End()
			shutdown()
			select {
			case <-arrived:
				if !trusted {
					t.Fatal("untrusted server accepted: TLS verification bypassed")
				}
			default:
				if trusted {
					t.Fatal("trusted server never received request")
				}
			}
			select {
			case <-redirected:
				t.Fatal("exporter followed redirect with sensitive telemetry")
			default:
			}
		})
	}
}

func TestInvalidCollectorSecurityConfigurationFailsStartup(t *testing.T) {
	for _, scenario := range []string{"missing-ca", "invalid-ca", "plaintext-auth", "insecure", "unpaired-client-key"} {
		t.Run(scenario, func(t *testing.T) {
			cleanEnvironment(t)
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://localhost:4318")
			switch scenario {
			case "missing-ca":
				t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", "./secret-nonexistent-ca.pem")
			case "invalid-ca":
				t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", certificateFile(t, []byte("secret-not-a-certificate")))
			case "plaintext-auth":
				t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
				t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20secret")
			case "insecure":
				t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "true")
			case "unpaired-client-key":
				t.Setenv("OTEL_EXPORTER_OTLP_CLIENT_KEY", "./secret-key")
			}
			_, err := Setup(context.Background(), slog.Default())
			if err == nil || strings.Contains(err.Error(), "secret") {
				t.Fatal("expected sanitized startup security error")
			}
		})
	}
}
