package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dcasati/mira/internal/foundryiq"
)

type Config struct {
	IQLinkingEnabled          bool
	IQPersonalEnabled         bool
	Profile                   string
	ProcedureRetrievalEnabled bool
	ManagedIdentityClientID   string
	WakeWord                  string
	// ConversationTimeout is how long mira waits after the last activity
	// before auto-expiring an idle conversation. Default raised from 45s
	// to 120s on 2026-08-17: a cold Foundry hosted-agent call
	// (query_foundry_iq_manuals against operator-persona-agent) measured
	// 35-56s end to end, which meant the conversation was expiring at or
	// before the answer even came back, leaving no window for a natural
	// follow-up question. See internal/foundryiq/client.go's Query doc
	// comment for the companion fix (chaining previous_response_id by
	// speaker, which survives this timeout resetting the Realtime
	// session).
	ConversationTimeout time.Duration
	WhisperModelPath    string
	MaxRXSeconds        int
	MaxTXSeconds        int
	AudioFile           string

	ZelloEndpoint  string
	ZelloUsername  string
	ZelloPassword  string
	ZelloChannel   string
	ZelloAuthToken string

	AzureOpenAIEndpoint           string
	AzureOpenAIRealtimeDeployment string
	AzureVoice                    string
	LookupFiller                  string

	FabricKQLEndpoint        string
	FabricKQLDatabase        string
	FabricKQLTable           string
	FabricKQLTokenScope      string
	TelemetryTimeColumn      string
	TelemetryDeviceColumn    string
	TelemetryDefaultLookback time.Duration
	TelemetryMaxRows         int

	// FoundryIQAgentName is the hosted agent (operator-persona-agent) that
	// mira calls via its Responses API; that agent owns all Fabric IQ /
	// manuals grounding internally, so mira itself no longer needs Search
	// endpoint/key or a delegated Fabric query-source token.
	//
	// FoundryIQDirectEndpoint, when set, overrides ProjectEndpoint/AgentName
	// entirely and calls a plain AKS-hosted agent (operator-agent-aks)
	// in-cluster instead, with no auth token and no Foundry-specific URL
	// shape. See internal/foundryiq/client.go's Config doc comment for why
	// this exists (Foundry's hosted-agent gateway adds ~16-20s of overhead
	// not present when calling an in-cluster agent directly).
	FoundryProjectEndpoint  string
	FoundryIQAgentName      string
	FoundryIQDirectEndpoint string
	FoundryIQMaxOutputChars int
	FoundryIQDirectAPIKey   string

	HTTPListenAddr string
	LogLevel       slog.Level
}

func Load() (Config, error) {
	cfg := Config{
		IQLinkingEnabled:              os.Getenv("MIRA_IQ_LINKING_ENABLED") == "true",
		IQPersonalEnabled:             os.Getenv("MIRA_IQ_PERSONAL_ENABLED") == "true",
		Profile:                       env("MIRA_PROFILE", "legacy"),
		ProcedureRetrievalEnabled:     os.Getenv("MIRA_PROCEDURE_RETRIEVAL_ENABLED") == "true",
		ManagedIdentityClientID:       os.Getenv("AZURE_CLIENT_ID"),
		WakeWord:                      env("MIRA_WAKE_WORD", "MIRA,OPERATOR,DISPATCHER"),
		ConversationTimeout:           durationEnv("MIRA_CONVERSATION_TIMEOUT", 120*time.Second),
		WhisperModelPath:              os.Getenv("MIRA_WHISPER_MODEL_PATH"),
		MaxRXSeconds:                  intEnv("MIRA_MAX_RX_SECONDS", 60),
		MaxTXSeconds:                  intEnv("MIRA_MAX_TX_SECONDS", 60),
		AudioFile:                     os.Getenv("MIRA_AUDIO_FILE"),
		ZelloEndpoint:                 env("ZELLO_ENDPOINT", "wss://zello.io/ws"),
		ZelloUsername:                 os.Getenv("ZELLO_USERNAME"),
		ZelloPassword:                 os.Getenv("ZELLO_PASSWORD"),
		ZelloChannel:                  os.Getenv("ZELLO_CHANNEL"),
		ZelloAuthToken:                os.Getenv("ZELLO_AUTH_TOKEN"),
		AzureOpenAIEndpoint:           os.Getenv("AZURE_OPENAI_ENDPOINT"),
		AzureOpenAIRealtimeDeployment: firstNonEmpty(os.Getenv("AZURE_OPENAI_REALTIME_DEPLOYMENT"), os.Getenv("AZURE_OPENAI_DEPLOYMENT_NAME")),
		AzureVoice:                    env("AZURE_OPENAI_REALTIME_VOICE", "alloy"),
		LookupFiller:                  env("MIRA_LOOKUP_FILLER", "Hold on."),
		FabricKQLEndpoint:             os.Getenv("FABRIC_KQL_ENDPOINT"),
		FabricKQLDatabase:             os.Getenv("FABRIC_KQL_DATABASE"),
		FabricKQLTable:                os.Getenv("FABRIC_KQL_TABLE"),
		FabricKQLTokenScope:           env("FABRIC_KQL_TOKEN_SCOPE", "https://kusto.kusto.windows.net/.default"),
		TelemetryTimeColumn:           env("MIRA_TELEMETRY_TIME_COLUMN", "Timestamp"),
		TelemetryDeviceColumn:         env("MIRA_TELEMETRY_DEVICE_COLUMN", "DeviceId"),
		TelemetryDefaultLookback:      durationEnv("MIRA_TELEMETRY_DEFAULT_LOOKBACK", 15*time.Minute),
		TelemetryMaxRows:              intEnv("MIRA_TELEMETRY_MAX_ROWS", 20),
		FoundryProjectEndpoint:        os.Getenv("FOUNDRY_PROJECT_ENDPOINT"),
		FoundryIQAgentName:            env("FOUNDRY_IQ_AGENT_NAME", "operator-persona-agent"),
		FoundryIQDirectEndpoint:       os.Getenv("FOUNDRY_IQ_DIRECT_ENDPOINT"),
		FoundryIQDirectAPIKey:         os.Getenv("FOUNDRY_IQ_DIRECT_API_KEY"),
		FoundryIQMaxOutputChars:       intEnv("FOUNDRY_IQ_MAX_OUTPUT_CHARS", 6000),
		HTTPListenAddr:                env("HTTP_LISTEN_ADDR", ":8080"),
		LogLevel:                      parseLogLevel(env("LOG_LEVEL", "INFO")),
	}
	if cfg.Profile == "iq-channel" {
		cfg.AzureOpenAIRealtimeDeployment = os.Getenv("AZURE_OPENAI_REALTIME_DEPLOYMENT")
		cfg.FoundryIQAgentName = ""
	}
	for _, name := range []string{"MIRA_IQ_LINKING_ENABLED", "MIRA_IQ_PERSONAL_ENABLED", "MIRA_PROCEDURE_RETRIEVAL_ENABLED"} {
		if value := os.Getenv(name); value != "" && value != "true" && value != "false" {
			return cfg, fmt.Errorf("%s must be true or false", name)
		}
	}
	return cfg, cfg.Validate()
}

func (c Config) Validate() error {
	var errs []error
	if c.ProcedureRetrievalEnabled && (c.Profile == "iq-channel" || strings.TrimSpace(c.FoundryIQDirectEndpoint) == "") {
		errs = append(errs, errors.New("MIRA_PROCEDURE_RETRIEVAL_ENABLED requires the direct operator router in legacy mode"))
	}
	if (c.IQLinkingEnabled || c.IQPersonalEnabled) && c.Profile != "iq-channel" {
		errs = append(errs, errors.New("account linking is available only in the isolated IQ profile"))
	}
	if c.IQPersonalEnabled && !c.IQLinkingEnabled {
		errs = append(errs, errors.New("personal access requires MIRA_IQ_LINKING_ENABLED"))
	}
	if c.IQLinkingEnabled && (strings.TrimSpace(c.ZelloChannel) == "" || strings.ContainsAny(c.ZelloChannel, "\r\n")) {
		errs = append(errs, errors.New("account linking requires an explicit Zello channel"))
	}
	if c.Profile != "" && c.Profile != "legacy" && c.Profile != "iq-channel" {
		errs = append(errs, errors.New("MIRA_PROFILE must be legacy or iq-channel"))
	}
	if c.Profile == "iq-channel" {
		if strings.TrimSpace(c.ManagedIdentityClientID) == "" {
			errs = append(errs, errors.New("AZURE_CLIENT_ID is required for the IQ channel realtime managed identity"))
		}
		if c.TelemetryEnabled() || c.FoundryProjectEndpoint != "" {
			errs = append(errs, errors.New("iq-channel forbids telemetry and hosted operator-agent settings"))
		}
		errs = append(errs, (foundryiq.Config{
			DirectEndpoint:    c.FoundryIQDirectEndpoint,
			DirectAPIKey:      c.FoundryIQDirectAPIKey,
			RequireDirectAuth: true,
		}).Validate())
	}
	if c.AudioFile != "" {
		if strings.TrimSpace(c.WhisperModelPath) == "" {
			return errors.New("MIRA_WHISPER_MODEL_PATH is required")
		}
		return errors.Join(errs...)
	}
	required := map[string]string{
		"MIRA_WHISPER_MODEL_PATH":          c.WhisperModelPath,
		"ZELLO_USERNAME":                   c.ZelloUsername,
		"ZELLO_PASSWORD":                   c.ZelloPassword,
		"ZELLO_CHANNEL":                    c.ZelloChannel,
		"ZELLO_AUTH_TOKEN":                 c.ZelloAuthToken,
		"AZURE_OPENAI_ENDPOINT":            c.AzureOpenAIEndpoint,
		"AZURE_OPENAI_REALTIME_DEPLOYMENT": c.AzureOpenAIRealtimeDeployment,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			errs = append(errs, fmt.Errorf("%s is required", name))
		}
	}
	if c.ConversationTimeout <= 0 {
		errs = append(errs, errors.New("MIRA_CONVERSATION_TIMEOUT must be positive"))
	}
	if c.MaxRXSeconds <= 0 {
		errs = append(errs, errors.New("MIRA_MAX_RX_SECONDS must be positive"))
	}
	if c.MaxTXSeconds <= 0 {
		errs = append(errs, errors.New("MIRA_MAX_TX_SECONDS must be positive"))
	}
	if !strings.HasPrefix(c.ZelloEndpoint, "wss://") {
		errs = append(errs, errors.New("ZELLO_ENDPOINT must use wss://"))
	}
	if c.TelemetryEnabled() {
		for name, value := range map[string]string{
			"FABRIC_KQL_ENDPOINT": c.FabricKQLEndpoint,
			"FABRIC_KQL_DATABASE": c.FabricKQLDatabase,
			"FABRIC_KQL_TABLE":    c.FabricKQLTable,
		} {
			if strings.TrimSpace(value) == "" {
				errs = append(errs, fmt.Errorf("%s is required when any Fabric KQL telemetry setting is provided", name))
			}
		}
		if c.TelemetryDefaultLookback <= 0 {
			errs = append(errs, errors.New("MIRA_TELEMETRY_DEFAULT_LOOKBACK must be positive"))
		}
		if c.TelemetryMaxRows <= 0 {
			errs = append(errs, errors.New("MIRA_TELEMETRY_MAX_ROWS must be positive"))
		}
	}
	if c.FoundryIQEnabled() {
		if strings.TrimSpace(c.FoundryIQDirectEndpoint) == "" {
			for name, value := range map[string]string{
				"FOUNDRY_PROJECT_ENDPOINT": c.FoundryProjectEndpoint,
				"FOUNDRY_IQ_AGENT_NAME":    c.FoundryIQAgentName,
			} {
				if strings.TrimSpace(value) == "" {
					errs = append(errs, fmt.Errorf("%s is required when any Foundry IQ setting is provided", name))
				}
			}
			if c.FoundryProjectEndpoint != "" && !strings.HasPrefix(c.FoundryProjectEndpoint, "https://") {
				errs = append(errs, errors.New("FOUNDRY_PROJECT_ENDPOINT must use https://"))
			}
		} else if !strings.HasPrefix(c.FoundryIQDirectEndpoint, "http://") && !strings.HasPrefix(c.FoundryIQDirectEndpoint, "https://") {
			errs = append(errs, errors.New("FOUNDRY_IQ_DIRECT_ENDPOINT must use http:// or https://"))
		}
		if c.FoundryIQMaxOutputChars <= 0 {
			errs = append(errs, errors.New("FOUNDRY_IQ_MAX_OUTPUT_CHARS must be positive"))
		}
	}
	return errors.Join(errs...)
}

func (c Config) TelemetryEnabled() bool {
	return strings.TrimSpace(c.FabricKQLEndpoint) != "" ||
		strings.TrimSpace(c.FabricKQLDatabase) != "" ||
		strings.TrimSpace(c.FabricKQLTable) != ""
}

// FoundryIQEnabled reports whether Foundry IQ is configured. It keys off
// FoundryProjectEndpoint or FoundryIQDirectEndpoint: FoundryIQAgentName
// always has a default ("operator-persona-agent") so its presence alone
// doesn't indicate intent to enable the feature.
func (c Config) FoundryIQEnabled() bool {
	return strings.TrimSpace(c.FoundryProjectEndpoint) != "" || strings.TrimSpace(c.FoundryIQDirectEndpoint) != ""
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func intEnv(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func durationEnv(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func parseLogLevel(value string) slog.Level {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func PrivateLogAttribute(groups []string, attr slog.Attr) slog.Attr {
	if len(groups) == 0 && (attr.Key == slog.MessageKey || attr.Key == slog.LevelKey || attr.Key == slog.TimeKey) {
		return attr
	}
	if attr.Value.Kind() == slog.KindString || attr.Value.Kind() == slog.KindAny {
		attr.Value = slog.StringValue("[redacted]")
		return attr
	}
	switch attr.Key {
	case "query", "transcript", "error", "speaker", "phrase", "arguments", "output",
		"text", "body", "answer", "code", "access_token", "refresh_token",
		"accessToken", "refreshToken", "authorization", "cookie":
		attr.Value = slog.StringValue("[redacted]")
	}
	return attr
}
