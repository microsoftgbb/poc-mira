package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/dcasati/mira/internal/audio"
	miraazure "github.com/dcasati/mira/internal/azure"
	"github.com/dcasati/mira/internal/config"
	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/foundryiq"
	"github.com/dcasati/mira/internal/health"
	"github.com/dcasati/mira/internal/metrics"
	"github.com/dcasati/mira/internal/telemetry"
	"github.com/dcasati/mira/internal/tracing"
	"github.com/dcasati/mira/internal/wakeword"
	"github.com/dcasati/mira/internal/zello"
)

type readiness struct {
	zello    *zello.Client
	detector wakeword.Detector
}

func (r readiness) Ready() bool {
	return r.zello != nil && r.zello.Ready() && r.detector != nil && r.detector.Ready()
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cfg, err := config.Load()
	logOptions := &slog.HandlerOptions{Level: cfg.LogLevel}
	if cfg.IQLinkingEnabled {
		logOptions.ReplaceAttr = config.PrivateLogAttribute
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, logOptions))
	if err != nil {
		logger.Error("config.invalid", "error", err)
		os.Exit(2)
	}
	slog.SetDefault(logger)
	shutdownTracing, err := tracing.Setup(ctx, logger)
	if err != nil {
		logger.Error("tracing.config_invalid", "error", err)
		os.Exit(2)
	}
	defer shutdownTracing()

	resampler := audio.LinearResampler{}
	detector, err := wakeword.NewWhisperDetector(cfg.WhisperModelPath, cfg.WakeWord)
	if err != nil {
		logger.Error("wakeword.load_failed", "error", err)
		os.Exit(1)
	}
	defer detector.Close()
	logger.Info("wakeword.model_loaded")

	if cfg.AudioFile != "" {
		if err := runAudioFile(ctx, cfg.AudioFile, detector, resampler, logger); err != nil {
			logger.Error("dev_audio.failed", "error", err)
			os.Exit(1)
		}
		return
	}

	m := &metrics.Metrics{}
	zelloClient := zello.NewClient(zello.Config{
		Endpoint:        cfg.ZelloEndpoint,
		Username:        cfg.ZelloUsername,
		Password:        cfg.ZelloPassword,
		Channel:         cfg.ZelloChannel,
		AuthToken:       cfg.ZelloAuthToken,
		MaxRXSeconds:    cfg.MaxRXSeconds,
		MaxTXSeconds:    cfg.MaxTXSeconds,
		DirectedReplies: cfg.Profile == "iq-channel",
		PrivateInbound:  cfg.IQPersonalEnabled,
	}, zello.NewOpusFactory(), resampler, logger, m)
	var telemetryTools *telemetry.ToolRunner
	if cfg.TelemetryEnabled() {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			logger.Error("telemetry.credential_failed", "error", err)
			os.Exit(1)
		}
		telemetryClient, err := telemetry.NewClient(telemetry.Config{
			Endpoint:        cfg.FabricKQLEndpoint,
			Database:        cfg.FabricKQLDatabase,
			Table:           cfg.FabricKQLTable,
			TimeColumn:      cfg.TelemetryTimeColumn,
			DeviceColumn:    cfg.TelemetryDeviceColumn,
			DefaultLookback: cfg.TelemetryDefaultLookback,
			MaxRows:         cfg.TelemetryMaxRows,
			TokenScope:      cfg.FabricKQLTokenScope,
		}, cred)
		if err != nil {
			logger.Error("telemetry.config_failed", "error", err)
			os.Exit(2)
		}
		telemetryTools = telemetry.NewToolRunner(telemetryClient)
		logger.Info("telemetry.enabled", "endpoint", cfg.FabricKQLEndpoint, "database", cfg.FabricKQLDatabase, "table", cfg.FabricKQLTable)
	}
	var foundryIQTools *foundryiq.ToolRunner
	var channelClient *foundryiq.Client
	if cfg.FoundryIQEnabled() {
		var cred azcore.TokenCredential
		if cfg.FoundryIQDirectEndpoint == "" {
			var err error
			cred, err = azidentity.NewDefaultAzureCredential(nil)
			if err != nil {
				logger.Error("foundry_iq.credential_failed", "error", err)
				os.Exit(1)
			}
		}
		foundryIQClient, err := foundryiq.NewClient(foundryiq.Config{
			ProjectEndpoint:           cfg.FoundryProjectEndpoint,
			AgentName:                 cfg.FoundryIQAgentName,
			DirectEndpoint:            cfg.FoundryIQDirectEndpoint,
			MaxOutputChars:            cfg.FoundryIQMaxOutputChars,
			DirectAPIKey:              cfg.FoundryIQDirectAPIKey,
			RequireDirectAuth:         cfg.Profile == "iq-channel",
			LinkingEnabled:            cfg.IQLinkingEnabled,
			PersonalEnabled:           cfg.IQPersonalEnabled,
			SourceChannel:             cfg.ZelloChannel,
			ProcedureRetrievalEnabled: cfg.ProcedureRetrievalEnabled,
		}, cred)
		if err != nil {
			logger.Error("foundry_iq.config_failed", "error", err)
			os.Exit(2)
		}
		foundryIQTools = foundryiq.NewToolRunner(foundryIQClient)
		if cfg.Profile == "iq-channel" {
			channelClient = foundryIQClient
			foundryIQTools = foundryiq.NewChannelToolRunner(foundryIQClient)
		}
		logger.Info("foundry_iq.enabled", "project_endpoint", cfg.FoundryProjectEndpoint, "agent", cfg.FoundryIQAgentName, "profile", cfg.Profile)
	}
	azureFactory, err := miraazure.NewFactory(miraazure.Config{
		Endpoint:                cfg.AzureOpenAIEndpoint,
		Deployment:              cfg.AzureOpenAIRealtimeDeployment,
		Voice:                   cfg.AzureVoice,
		LookupFiller:            cfg.LookupFiller,
		TelemetryTool:           telemetryTools,
		FoundryIQTool:           foundryIQTools,
		IQChannel:               cfg.Profile == "iq-channel",
		PersonalChannel:         cfg.IQPersonalEnabled,
		ManagedIdentityClientID: cfg.ManagedIdentityClientID,
	}, resampler, logger)
	if err != nil {
		logger.Error("azure.credential_failed", "error", err)
		os.Exit(1)
	}
	var transmitter conversation.Transmitter = zelloClient
	if cfg.IQPersonalEnabled {
		transmitter = foundryiq.GuardedTransmitter{Client: channelClient, Next: zelloClient}
	}
	manager := conversation.NewManager(cfg.ConversationTimeout, cfg.ZelloUsername, cfg.WakeWord, detector, resampler, azureFactory, transmitter, logger, m)
	manager.IsolateSpeakers = cfg.Profile == "iq-channel"
	healthServer := health.New(cfg.HTTPListenAddr, readiness{zello: zelloClient, detector: detector}, m.Handler(), logger)

	errCh := make(chan error, 4)
	go func() { errCh <- healthServer.Run(ctx) }()
	go func() { errCh <- zelloClient.Run(ctx) }()
	go manager.RunExpiryLoop(ctx)
	go func() {
		lastRevision := ""
		authorize := func(speaker string) (context.Context, error) {
			if !cfg.IQPersonalEnabled {
				return ctx, nil
			}
			turn, revision, err := channelClient.AuthorizeSpeaker(ctx, speaker)
			if err != nil {
				manager.End(ctx, "personal_authorization_failed")
				_ = zelloClient.TransmitText(conversation.WithSpeaker(ctx, speaker),
					"Private account authorization failed. Send /iq link privately to this bot or open IQ account linking. No private answer was delivered.")
				return ctx, err
			}
			if revision != lastRevision {
				manager.End(ctx, "account_link_changed")
				lastRevision = revision
			}
			return turn, nil
		}
		for {
			select {
			case <-ctx.Done():
				errCh <- nil
				return
			case t := <-zelloClient.Transmissions():
				turn, err := authorize(t.Speaker)
				if err != nil {
					continue
				}
				if err := manager.HandleTransmission(turn, t); err != nil && !errors.Is(err, context.Canceled) {
					m.ErrorsTotal.Add(1)
					logger.Error("conversation.handle_failed", "error", err, "speaker", t.Speaker)
				}
			case text := <-zelloClient.TextMessages():
				if channelClient != nil && cfg.IQLinkingEnabled {
					handled, err := channelClient.HandleLinkCommand(ctx, text, cfg.ZelloUsername, zelloClient)
					if handled {
						manager.End(ctx, "account_link_command")
						if err != nil && text.Private {
							_ = zelloClient.TransmitText(conversation.WithSpeaker(ctx, text.Speaker),
								"Account linking did not complete. Request a fresh private code or use the IQ account-linking page.")
						}
						continue
					}
				}
				turn, err := authorize(text.Speaker)
				if err != nil {
					continue
				}
				if err := manager.HandleTextMessage(turn, text); err != nil && !errors.Is(err, context.Canceled) {
					m.ErrorsTotal.Add(1)
					logger.Error("conversation.text_handle_failed", "error", err, "speaker", text.Speaker)
				}
			}
		}
	}()

	logger.Info("service.started", "channel", cfg.ZelloChannel)
	err = <-errCh
	stop()
	manager.End(context.Background(), "shutdown")
	shutdownTracing()
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.Canceled) {
		logger.Error("service.stopped", "error", err)
		os.Exit(1)
	}
	logger.Info("service.shutdown")
}

func runAudioFile(ctx context.Context, path string, detector wakeword.Detector, resampler audio.Resampler, logger *slog.Logger) error {
	pcm, err := audio.ReadWAVPCM16Mono(path)
	if err != nil {
		return err
	}
	wakePCM, err := resampler.Resample(pcm.Samples, pcm.SampleRate, audio.WakeSampleRate)
	if err != nil {
		return err
	}
	result, err := detector.Detect(ctx, wakePCM, audio.WakeSampleRate)
	if err != nil {
		return err
	}
	logger.Info("dev_audio.result", "activated", result.Activated, "transcript", result.Transcript, "query", result.Query)
	fmt.Printf("activated=%t\ntranscript=%s\nquery=%s\n", result.Activated, result.Transcript, result.Query)
	return nil
}
