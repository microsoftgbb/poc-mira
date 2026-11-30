package azure

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/dcasati/mira/internal/audio"
	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/foundryiq"
	"github.com/dcasati/mira/internal/telemetry"
)

const TokenScope = "https://ai.azure.com/.default"

type Config struct {
	Endpoint                string
	Deployment              string
	Voice                   string
	LookupFiller            string
	TelemetryTool           *telemetry.ToolRunner
	FoundryIQTool           *foundryiq.ToolRunner
	IQChannel               bool
	PersonalChannel         bool
	ManagedIdentityClientID string
}

type Factory struct {
	cfg       Config
	cred      azcore.TokenCredential
	resampler audio.Resampler
	logger    *slog.Logger
}

func NewFactory(cfg Config, resampler audio.Resampler, logger *slog.Logger) (*Factory, error) {
	var cred azcore.TokenCredential
	var err error
	if cfg.IQChannel {
		if strings.TrimSpace(cfg.ManagedIdentityClientID) == "" ||
			cfg.TelemetryTool != nil || cfg.FoundryIQTool == nil ||
			cfg.FoundryIQTool.ToolName() != "query_iq_channel" {
			return nil, errors.New("IQ channel requires its managed identity and only the read-only query tool")
		}
		cred, err = azidentity.NewManagedIdentityCredential(&azidentity.ManagedIdentityCredentialOptions{
			ID: azidentity.ClientID(cfg.ManagedIdentityClientID),
		})
	} else {
		cred, err = azidentity.NewDefaultAzureCredential(nil)
	}
	if err != nil {
		return nil, err
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	return &Factory{cfg: cfg, cred: cred, resampler: resampler, logger: logger}, nil
}

func (f *Factory) NewSession(ctx context.Context) (conversation.AzureSession, error) {
	return newRealtimeSession(ctx, f.cfg, f.cred, f.resampler, f.logger)
}
