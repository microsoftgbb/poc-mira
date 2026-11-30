package config

import (
	"strings"
	"testing"
)

func TestProcedureRetrievalRequiresDirectLegacyRouter(t *testing.T) {
	cfg := Config{AudioFile: "input.wav", WhisperModelPath: "fixture", ProcedureRetrievalEnabled: true}
	if err := cfg.Validate(); err == nil {
		t.Fatal("procedure retrieval accepted without a direct router")
	}
	cfg.FoundryIQDirectEndpoint = "http://router.test"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Profile = "iq-channel"
	if err := cfg.Validate(); err == nil {
		t.Fatal("procedure retrieval accepted in the isolated IQ profile")
	}
}

func TestProcedureRetrievalFlagIsStrictAndDefaultsOff(t *testing.T) {
	t.Setenv("MIRA_PROFILE", "legacy")
	t.Setenv("MIRA_AUDIO_FILE", "input.wav")
	t.Setenv("MIRA_WHISPER_MODEL_PATH", "fixture")
	t.Setenv("FOUNDRY_IQ_DIRECT_ENDPOINT", "http://router.test")
	t.Setenv("MIRA_IQ_LINKING_ENABLED", "false")
	t.Setenv("MIRA_IQ_PERSONAL_ENABLED", "false")
	t.Setenv("MIRA_PROCEDURE_RETRIEVAL_ENABLED", "")
	cfg, err := Load()
	if err != nil || cfg.ProcedureRetrievalEnabled {
		t.Fatalf("default cfg=%v error=%v", cfg.ProcedureRetrievalEnabled, err)
	}
	t.Setenv("MIRA_PROCEDURE_RETRIEVAL_ENABLED", "true")
	cfg, err = Load()
	if err != nil || !cfg.ProcedureRetrievalEnabled {
		t.Fatalf("enabled cfg=%v error=%v", cfg.ProcedureRetrievalEnabled, err)
	}
	t.Setenv("MIRA_PROCEDURE_RETRIEVAL_ENABLED", "tru")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "MIRA_PROCEDURE_RETRIEVAL_ENABLED") {
		t.Fatal("invalid flag was silently ignored")
	}
}
