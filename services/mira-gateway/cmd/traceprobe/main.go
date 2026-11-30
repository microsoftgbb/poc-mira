// traceprobe is an explicitly invoked, radio-silent deployment acceptance probe.
package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dcasati/mira/internal/audio"
	"github.com/dcasati/mira/internal/azure"
	"github.com/dcasati/mira/internal/foundryiq"
	"github.com/dcasati/mira/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout))
}

func run(ctx context.Context, args []string, output io.Writer) int {
	logger := slog.New(slog.NewJSONHandler(output, nil))
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	defer slog.SetDefault(previousLogger)
	flags := flag.NewFlagSet("traceprobe", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	confirmed := flags.Bool("run", false, "explicitly enable the synthetic probe")
	question := flags.String("question", "Which operating procedure sources are available?", "synthetic read-only router question")
	procedure := flags.Bool("procedure", false, "use the configured curated procedure route")
	timeout := flags.Duration("timeout", 90*time.Second, "total probe deadline (maximum 2 minutes)")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !*confirmed ||
		*timeout <= 0 || *timeout > 2*time.Minute || strings.TrimSpace(*question) == "" || len(*question) > 2000 {
		logger.Error("traceprobe.invalid_arguments", "usage", "traceprobe --run [--procedure] [--question TEXT] [--timeout 90s]")
		return 2
	}
	endpoint := os.Getenv("AZURE_OPENAI_ENDPOINT")
	deployment := os.Getenv("AZURE_OPENAI_REALTIME_DEPLOYMENT")
	if deployment == "" {
		deployment = os.Getenv("AZURE_OPENAI_DEPLOYMENT_NAME")
	}
	if endpoint == "" || deployment == "" || os.Getenv("FOUNDRY_IQ_DIRECT_ENDPOINT") == "" {
		logger.Error("traceprobe.config_invalid", "required", "AZURE_OPENAI_ENDPOINT, AZURE_OPENAI_REALTIME_DEPLOYMENT, FOUNDRY_IQ_DIRECT_ENDPOINT")
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	shutdown, err := tracing.Setup(ctx, logger)
	if err != nil {
		logger.Error("traceprobe.tracing_config_invalid")
		return 2
	}
	defer shutdown()
	ctx, span := tracing.Start(ctx, "synthetic.gateway.acceptance", trace.WithNewRoot(),
		trace.WithAttributes(attribute.Bool("test.synthetic", true)))
	defer span.End()
	if !span.IsRecording() {
		logger.Error("traceprobe.recording_required", "hint", "configure OTLP tracing with OTEL_TRACES_SAMPLER=always_on")
		return 2
	}
	router, err := foundryiq.NewClient(foundryiq.Config{
		DirectEndpoint:            os.Getenv("FOUNDRY_IQ_DIRECT_ENDPOINT"),
		DirectAPIKey:              os.Getenv("FOUNDRY_IQ_DIRECT_API_KEY"),
		ProcedureRetrievalEnabled: *procedure,
	}, nil)
	if err != nil {
		span.SetStatus(codes.Error, "probe configuration failed")
		logger.Error("traceprobe.router_config_invalid")
		return 2
	}
	voice := os.Getenv("AZURE_OPENAI_REALTIME_VOICE")
	factory, err := azure.NewFactory(azure.Config{
		Endpoint: endpoint, Deployment: deployment, Voice: voice,
	}, audio.LinearResampler{}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		span.SetStatus(codes.Error, "probe configuration failed")
		logger.Error("traceprobe.realtime_config_invalid")
		return 2
	}
	// Existing clients receive the synthetic context; no user/speaker/linking
	// context is supplied. Returned router content and audio are never printed.
	var result foundryiq.QueryResult
	if *procedure {
		result, err = router.QueryProcedure(ctx, *question)
	} else {
		result, err = router.Query(ctx, *question)
	}
	routerOK := err == nil && strings.TrimSpace(result.Answer) != ""
	samples, voiceErr := factory.ProbeReady(ctx)
	realtimeOK := voiceErr == nil && samples > 0
	if !routerOK || !realtimeOK {
		span.SetStatus(codes.Error, "synthetic probe failed")
	}
	logger.Info("traceprobe.complete", "synthetic", true,
		"trace_id", span.SpanContext().TraceID().String(),
		"router_ok", routerOK, "realtime_ok", realtimeOK, "audio_samples_discarded", samples)
	if !routerOK || !realtimeOK {
		return 1
	}
	return 0
}
