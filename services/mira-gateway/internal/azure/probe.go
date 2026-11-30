package azure

import (
	"context"
	"errors"

	"github.com/dcasati/mira/internal/tracing"
	"go.opentelemetry.io/otel/trace"
)

// ProbeReady creates a separate bounded Realtime session, asks for READY audio,
// and discards it. It never constructs or invokes a radio transmitter.
func (f *Factory) ProbeReady(ctx context.Context) (samples int, resultErr error) {
	if _, bounded := ctx.Deadline(); !bounded {
		return 0, errors.New("Realtime probe requires a deadline")
	}
	cfg := f.cfg
	cfg.LookupFiller = "READY"
	cfg.TelemetryTool, cfg.FoundryIQTool = nil, nil
	cfg.IQChannel, cfg.PersonalChannel = false, false
	session, err := newRealtimeSession(ctx, cfg, f.cred, f.resampler, f.logger)
	if err != nil {
		return 0, err
	}
	defer session.conn.Close()
	// Interrupt blocked WebSocket reads/writes as well as event-channel waits.
	stop := context.AfterFunc(ctx, func() { _ = session.conn.Close() })
	defer stop()
	trace.SpanFromContext(ctx).AddLink(tracing.Link(session.ConnectionSpanContext()))
	ctx, span := tracing.Start(ctx, "synthetic.realtime.ready")
	defer func() { tracing.Finish(span, resultErr) }()
	err = session.sayLookupFiller(ctx, func(_ context.Context, pcm []int16, _ int) error {
		samples += len(pcm)
		return nil
	})
	if err != nil {
		return samples, err
	}
	if samples == 0 {
		return 0, errors.New("Realtime probe returned no audio")
	}
	return samples, nil
}
