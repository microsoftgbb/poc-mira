package azure

import (
	"context"
	"strings"
	"time"

	"github.com/dcasati/mira/internal/conversation"
	"go.opentelemetry.io/otel/trace"
)

const lookupFillerGrace = 250 * time.Millisecond

func (s *RealtimeSession) runAudioFunctionsAndRespond(ctx context.Context, calls []functionCall, interims conversation.ToolInterims) error {
	hasLookup := false
	for _, call := range calls {
		if call.Name != "send_zello_chat_message" {
			hasLookup = true
		}
	}
	if !hasLookup || interims.Audio == nil || strings.TrimSpace(s.filler) == "" {
		return s.runFunctionsAndRespond(ctx, calls, "audio", interims.Text)
	}

	var outputs []functionOutput
	err := lookupWithFiller(ctx, lookupFillerGrace, func(ctx context.Context) error {
		for _, call := range calls {
			result, err := s.executeFunction(ctx, call, interims.Text)
			if err != nil {
				return err
			}
			outputs = append(outputs, result)
		}
		return nil
	}, func(ctx context.Context) error {
		return s.sayLookupFiller(ctx, interims.Audio)
	})
	if err != nil {
		return err
	}

	// Filler exclusively owns Realtime events/writes until its response completes.
	for _, result := range outputs {
		if err := s.publishFunctionOutput(ctx, result); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err = s.createToolResponse("audio", outputs)
	if err == nil {
		trace.SpanFromContext(ctx).AddEvent("realtime.response.requested")
	}
	return err
}

func lookupWithFiller(ctx context.Context, grace time.Duration, lookup, filler func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- lookup(workCtx) }()

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		cancel()
		<-done
		return ctx.Err()
	case <-timer.C:
	}

	select {
	case err := <-done:
		return err
	default:
	}
	if err := filler(workCtx); err != nil {
		cancel()
		<-done
		return err
	}
	return <-done
}
