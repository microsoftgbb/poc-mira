package foundryiq

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestChannelDirectAuthenticationAndStatelessContract(t *testing.T) {
	key := strings.Repeat("a", 64)
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/api/channel/responses" || r.Header.Get("Authorization") != "Bearer "+key {
			t.Error("incorrect endpoint or service authentication")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 1 || body["input"] != "maintenance status" {
			t.Errorf("unexpected request: %#v", body)
		}
		_, _ = w.Write([]byte(`{"id":"channel_1","output_text":"Three tasks."}`))
	}))
	defer server.Close()
	client, err := NewClient(Config{
		DirectEndpoint: server.URL + "/api/channel", DirectAPIKey: key, RequireDirectAuth: true,
	}, failingCredential{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		result, err := client.Query(WithConversationKey(context.Background(), "speaker"), "maintenance status")
		if err != nil || result.Answer != "Three tasks." || result.AgentName != "iq-channel" {
			t.Fatalf("result=%+v err=%v", result, err)
		}
	}
	if calls != 2 {
		t.Fatal("missing calls")
	}
}

func TestAuthenticatedDirectRejectsUnsafeConfigurationAndRedirect(t *testing.T) {
	key := strings.Repeat("a", 64)
	for _, endpoint := range []string{"", "http://public.example/api/channel", "https://user:pass@example.test", "https://example.test?key=x", "https://example.test#fragment"} {
		if _, err := NewClient(Config{DirectEndpoint: endpoint, DirectAPIKey: key, RequireDirectAuth: true}, nil); err == nil {
			t.Errorf("accepted unsafe endpoint %q", endpoint)
		}
	}
	if _, err := NewClient(Config{DirectEndpoint: "https://example.test", RequireDirectAuth: true}, nil); err == nil {
		t.Fatal("accepted missing credential")
	}
	redirected := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/destination" {
			redirected = true
		}
		http.Redirect(w, r, "/destination", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, DirectAPIKey: key, RequireDirectAuth: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Query(context.Background(), "test"); err == nil || redirected {
		t.Fatal("authenticated redirect was followed")
	}
}

func TestChannelRunnerExposesOnlyQuery(t *testing.T) {
	runner := NewChannelToolRunner(&Client{})
	defs := runner.Definitions()
	if len(defs) != 1 || defs[0].Name != "query_iq_channel" {
		t.Fatalf("definitions=%+v", defs)
	}

	for _, name := range []string{"query_foundry_iq_manuals", "send_zello_chat_message", "get_device_telemetry"} {
		if _, err := runner.Run(context.Background(), name, `{}`); err == nil {
			t.Errorf("accepted forbidden tool %s", name)
		}
	}
	if NewToolRunner(&Client{}).ToolName() != "query_foundry_iq_manuals" {
		t.Fatal("legacy default changed")
	}
}

func TestChannelDoesNotTurnErrorsOrIncompleteResultsIntoAnswers(t *testing.T) {
	for _, body := range []string{
		`{"id":"r"}`,
		`{"output_text":"missing response id"}`,
		`{"id":"r","output_text":"more than the configured limit"}`,
	} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := NewClient(Config{
				DirectEndpoint: server.URL, DirectAPIKey: strings.Repeat("a", 64),
				RequireDirectAuth: true, MaxOutputChars: 10,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Query(context.Background(), "test"); err == nil {
				t.Fatal("incomplete answer accepted")
			}
		})
	}
}
