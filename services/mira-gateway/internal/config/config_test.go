package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLinkingFlagsAndPrivateLogRedaction(t *testing.T) {
	cfg := Config{AudioFile: "test.wav", WhisperModelPath: "fixture", IQLinkingEnabled: true}
	if err := cfg.Validate(); err == nil {
		t.Fatal("legacy profile accepted linking")
	}
	cfg.IQLinkingEnabled = false
	cfg.IQPersonalEnabled = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("personal access accepted without linking")
	}
	for _, name := range []string{"query", "transcript", "error", "accessToken", "refreshToken", "code", "tool", "unrecognized_payload"} {
		if PrivateLogAttribute(nil, slog.String(name, "private-data")).Value.String() != "[redacted]" {
			t.Errorf("%s was not redacted", name)
		}
	}
	if PrivateLogAttribute(nil, slog.Int("http_status", 401)).Value.Int64() != 401 {
		t.Fatal("safe diagnostics lost")
	}
}

func TestIQProfileFailsClosedWithoutChangingLegacyDefaults(t *testing.T) {
	cfg := Config{
		AudioFile: "test.wav", WhisperModelPath: "model",
		Profile: "iq-channel", ManagedIdentityClientID: "test-identity",
		FoundryIQDirectEndpoint: "https://example.test/api/channel",
		FoundryIQDirectAPIKey:   strings.Repeat("a", 64),
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.FoundryIQDirectAPIKey = "" },
		func(c *Config) { c.FoundryIQDirectEndpoint = "http://public.example" },
		func(c *Config) { c.FabricKQLEndpoint = "https://telemetry.test" },
		func(c *Config) { c.FoundryProjectEndpoint = "https://operator.test" },
		func(c *Config) { c.ManagedIdentityClientID = "" },
	} {
		bad := cfg
		change(&bad)
		if err := bad.Validate(); err == nil {
			t.Fatal("unsafe IQ profile accepted")
		}
	}
	cfg.Profile = ""
	cfg.FoundryIQDirectAPIKey = ""
	cfg.ManagedIdentityClientID = ""
	if err := cfg.Validate(); err != nil {
		t.Fatal("legacy settings changed", err)
	}
}

func TestConfigValidateRequiresProductionSettings(t *testing.T) {
	err := (Config{ConversationTimeout: 45 * time.Second, MaxRXSeconds: 60, MaxTXSeconds: 60, ZelloEndpoint: "wss://zello.io/ws"}).Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestConfigValidateDevAudioMode(t *testing.T) {
	cfg := Config{AudioFile: "input.wav", WhisperModelPath: "/models/ggml-tiny.en.bin"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

func TestConfigValidateTelemetryRequiresCompleteSettings(t *testing.T) {
	cfg := Config{
		ConversationTimeout:           45 * time.Second,
		WhisperModelPath:              "/models/ggml-tiny.en.bin",
		MaxRXSeconds:                  60,
		MaxTXSeconds:                  60,
		ZelloEndpoint:                 "wss://zello.io/ws",
		ZelloUsername:                 "mira",
		ZelloPassword:                 "secret",
		ZelloChannel:                  "factory",
		ZelloAuthToken:                "token",
		AzureOpenAIEndpoint:           "https://example.openai.azure.com",
		AzureOpenAIRealtimeDeployment: "gpt-realtime",
		FabricKQLEndpoint:             "https://cluster.kusto.fabric.microsoft.com",
		TelemetryDefaultLookback:      15 * time.Minute,
		TelemetryMaxRows:              20,
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for missing Fabric database/table")
	}
}

func TestConfigValidateFoundryIQRequiresCompleteSettings(t *testing.T) {
	cfg := Config{
		ConversationTimeout:           45 * time.Second,
		WhisperModelPath:              "/models/ggml-tiny.en.bin",
		MaxRXSeconds:                  60,
		MaxTXSeconds:                  60,
		ZelloEndpoint:                 "wss://zello.io/ws",
		ZelloUsername:                 "operator",
		ZelloPassword:                 "secret",
		ZelloChannel:                  "factory",
		ZelloAuthToken:                "token",
		AzureOpenAIEndpoint:           "https://example.openai.azure.com",
		AzureOpenAIRealtimeDeployment: "gpt-realtime",
		FoundryProjectEndpoint:        "https://example.services.ai.azure.com/api/projects/factory",
		FoundryIQMaxOutputChars:       6000,
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for missing Foundry IQ agent name")
	}
}
