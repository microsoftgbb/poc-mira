// Package tracing exports only deliberately selected, content-free trace data.
package tracing

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const scope = "github.com/dcasati/mira/gateway"

// Setup is opt-in: an explicit OTLP endpoint is required. It never probes the
// collector. Resource/environment detectors and HTTP auto-instrumentation are
// intentionally absent: they can disclose identity, URLs, or request contents.
func Setup(ctx context.Context, logger *slog.Logger) (func(), error) {
	nothing := func() {}
	disabled := false
	if value := os.Getenv("OTEL_SDK_DISABLED"); value != "" {
		var err error
		disabled, err = strconv.ParseBool(value)
		if err != nil {
			return nothing, errors.New("invalid OTEL_SDK_DISABLED")
		}
	}
	exporters := os.Getenv("OTEL_TRACES_EXPORTER")
	if disabled || exporters == "none" {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return nothing, nil
	}
	if exporters != "" && exporters != "otlp" {
		return nothing, errors.New("OTEL_TRACES_EXPORTER must be otlp or none")
	}
	endpoint := firstEnv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		if exporters == "otlp" {
			return nothing, errors.New("OTLP tracing requires an explicit endpoint")
		}
		otel.SetTracerProvider(noop.NewTracerProvider())
		return nothing, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nothing, errors.New("OTLP endpoint must be HTTP(S) without credentials, query or fragment")
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		u.Path = path.Join(u.Path, "v1/traces")
		u.RawPath = ""
		endpoint = u.String()
	}
	protocol := firstEnv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "OTEL_EXPORTER_OTLP_PROTOCOL")
	if protocol != "" && protocol != "http/protobuf" {
		return nothing, errors.New("only OTLP http/protobuf tracing is supported")
	}
	if value := os.Getenv("OTEL_PROPAGATORS"); value != "" && value != "tracecontext" {
		return nothing, errors.New("only tracecontext propagation is supported")
	}
	if os.Getenv("OTEL_RESOURCE_ATTRIBUTES") != "" {
		return nothing, errors.New("OTEL_RESOURCE_ATTRIBUTES is unsupported; use OTEL_SERVICE_NAME")
	}
	if err := validateExporterEnvironment(); err != nil {
		return nothing, err
	}
	tlsConfig, err := configuredTLS()
	if err != nil {
		return nothing, err
	}
	if u.Scheme != "https" && (tlsConfig.RootCAs != nil || len(tlsConfig.Certificates) != 0 ||
		firstEnv("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "OTEL_EXPORTER_OTLP_HEADERS") != "") {
		return nothing, errors.New("OTLP certificates and authentication headers require HTTPS")
	}
	timeout := 2 * time.Second
	if value := firstEnv("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "OTEL_EXPORTER_OTLP_TIMEOUT"); value != "" {
		ms, err := strconv.Atoi(value)
		if err != nil || ms < 1 || ms > 10000 {
			return nothing, errors.New("OTLP timeout must be 1-10000 milliseconds")
		}
		timeout = time.Duration(ms) * time.Millisecond
	}
	sampler, err := configuredSampler()
	if err != nil {
		return nothing, err
	}
	service := os.Getenv("OTEL_SERVICE_NAME")
	if service == "" {
		service = "mira-gateway"
	}
	if len(service) > 128 || strings.ContainsAny(service, "\r\n") {
		return nothing, errors.New("invalid OTEL_SERVICE_NAME")
	}
	// Never log raw exporter errors (they can include endpoint/header values).
	var lastError atomic.Int64
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		now := time.Now().Unix()
		last := lastError.Load()
		if now-last >= 60 && lastError.CompareAndSwap(last, now) {
			logger.Warn("tracing.export_failed")
		}
	}))
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(endpoint),
		otlptracehttp.WithTimeout(timeout),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
		otlptracehttp.WithHTTPClient(&http.Client{
			Transport: transport,
			Timeout:   timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("OTLP redirects are disabled")
			},
		}),
	)
	if err != nil {
		transport.CloseIdleConnections()
		return nothing, errors.New("OTLP trace exporter initialization failed")
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		sdktrace.WithSampler(sampler),
		sdktrace.WithSpanLimits(sdktrace.SpanLimits{
			AttributeValueLengthLimit: 128, AttributeCountLimit: 16,
			EventCountLimit: 32, LinkCountLimit: 4,
			AttributePerEventCountLimit: 4, AttributePerLinkCountLimit: 0,
		}),
		sdktrace.WithBatcher(exporter,
			sdktrace.WithMaxQueueSize(1024), sdktrace.WithMaxExportBatchSize(128),
			sdktrace.WithBatchTimeout(time.Second), sdktrace.WithExportTimeout(timeout)),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	logger.Info("tracing.enabled")
	var once sync.Once
	return func() {
		once.Do(func() {
			defer transport.CloseIdleConnections()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if provider.Shutdown(shutdownCtx) != nil {
				logger.Warn("tracing.shutdown_incomplete")
			}
		})
	}, nil
}

func validateExporterEnvironment() error {
	// The SDK warns and falls back for some malformed env values. Validate before
	// constructing it so those warnings cannot reveal a secret or select localhost.
	for _, prefix := range []string{"OTEL_EXPORTER_OTLP_", "OTEL_EXPORTER_OTLP_TRACES_"} {
		if value := os.Getenv(prefix + "COMPRESSION"); value != "" && value != "gzip" && value != "none" {
			return errors.New("unsupported OTLP compression")
		}
		if value := os.Getenv(prefix + "INSECURE"); value != "" {
			insecure, err := strconv.ParseBool(value)
			if err != nil || insecure {
				return errors.New("invalid OTLP insecure setting")
			}
		}
		if headers := os.Getenv(prefix + "HEADERS"); headers != "" {
			for _, pair := range strings.Split(headers, ",") {
				key, value, ok := strings.Cut(strings.TrimSpace(pair), "=")
				decoded, err := url.PathUnescape(value)
				if !ok || key == "" || err != nil || strings.ContainsAny(decoded, "\r\n") {
					return errors.New("invalid OTLP headers")
				}
				for _, c := range key {
					if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
						strings.ContainsRune("!#$%&'*+-.^_`|~", c)) {
						return errors.New("invalid OTLP headers")
					}
				}
			}
		}
	}
	return nil
}

func configuredTLS() (*tls.Config, error) {
	// Load the standard SDK file settings explicitly so bad mounts fail startup
	// instead of producing raw SDK warnings and falling back to system trust.
	// Headers remain parsed by the SDK. A custom HTTP client prevents redirects
	// from forwarding bearer credentials or telemetry to another destination.
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if file := firstEnv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", "OTEL_EXPORTER_OTLP_CERTIFICATE"); file != "" {
		pem, err := os.ReadFile(file)
		if err != nil {
			return nil, errors.New("OTLP trusted certificate could not be read")
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("OTLP trusted certificate is not valid PEM")
		}
	}
	cert := firstEnv("OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE")
	key := firstEnv("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY", "OTEL_EXPORTER_OTLP_CLIENT_KEY")
	if cert != "" || key != "" {
		if cert == "" || key == "" {
			return nil, errors.New("OTLP mutual TLS requires both client certificate and key")
		}
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, errors.New("OTLP client certificate/key could not be loaded")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

func firstEnv(keys ...string) string {
	for _, key := range keys {
		if value := os.Getenv(key); value != "" {
			return value
		}
	}
	return ""
}

func configuredSampler() (sdktrace.Sampler, error) {
	switch os.Getenv("OTEL_TRACES_SAMPLER") {
	case "", "parentbased_always_on":
		return sdktrace.ParentBased(sdktrace.AlwaysSample()), nil
	case "always_on":
		return sdktrace.AlwaysSample(), nil
	case "always_off":
		return sdktrace.NeverSample(), nil
	case "parentbased_always_off":
		return sdktrace.ParentBased(sdktrace.NeverSample()), nil
	case "traceidratio", "parentbased_traceidratio":
		ratio, err := strconv.ParseFloat(os.Getenv("OTEL_TRACES_SAMPLER_ARG"), 64)
		if err != nil || !(ratio >= 0 && ratio <= 1) {
			return nil, errors.New("OTEL_TRACES_SAMPLER_ARG must be between 0 and 1")
		}
		sampler := sdktrace.TraceIDRatioBased(ratio)
		if os.Getenv("OTEL_TRACES_SAMPLER") == "parentbased_traceidratio" {
			sampler = sdktrace.ParentBased(sampler)
		}
		return sampler, nil
	default:
		return nil, errors.New("unsupported OTEL_TRACES_SAMPLER")
	}
}

func Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	return otel.Tracer(scope).Start(ctx, name, options...)
}

// Link preserves correlation IDs and flags only. Collector versions that cannot
// sanitize individual links must never receive attributes or vendor tracestate.
func Link(connection trace.SpanContext) trace.Link {
	return trace.Link{SpanContext: trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: connection.TraceID(), SpanID: connection.SpanID(), TraceFlags: connection.TraceFlags(),
	})}
}

// Finish never records the error text or an exception event.
func Finish(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "operation failed")
	}
	span.End()
}

func Inject(ctx context.Context, headers http.Header) {
	// Use only W3C trace context, even if another library installs baggage globally.
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(headers))
}
