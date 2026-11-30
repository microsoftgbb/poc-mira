package foundryiq

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dcasati/mira/internal/conversation"
)

type privateTX struct {
	speaker, text string
	sent          int
}

func (tx *privateTX) TransmitText(ctx context.Context, text string) error {
	tx.speaker = conversation.SpeakerFromContext(ctx)
	tx.text = text
	tx.sent++
	return nil
}
func (tx *privateTX) TransmitPCM(context.Context, []int16, int) error { tx.sent++; return nil }

func TestPersonalQueryUsesOnlyActualSenderAndConfiguredSource(t *testing.T) {
	calls := 0
	revision := "11111111-1111-4111-8111-111111111111"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["sender"] != "actual-speaker" || body["mode"] != "personal" || len(body) != 4 ||
			body["link_revision"] != revision ||
			r.Header.Get("X-IQ-Channel") != "isolated-channel" {
			t.Errorf("sender/source substitution: %#v", body)
		}
		_, _ = w.Write([]byte(`{"id":"r","output_text":"Authorized read."}`))
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, RequireDirectAuth: true,
		DirectAPIKey: strings.Repeat("a", 64), LinkingEnabled: true, PersonalEnabled: true,
		SourceChannel: "isolated-channel"}, failingCredential{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Query(WithConversationKey(context.Background(), "guessed-user"), "test"); err == nil {
		t.Fatal("conversation key was treated as an authenticated sender")
	}
	if _, err := client.Query(WithSender(context.Background(), "actual-speaker"), "test"); err == nil {
		t.Fatal("personal query accepted without an authorized turn revision")
	}
	turn := context.WithValue(WithSender(context.Background(), "actual-speaker"), revisionKey{}, revision)
	if _, err := client.Query(turn, "use someone else's identity"); err != nil {
		t.Fatal(err)
	}
	runner := NewChannelToolRunner(client)
	if _, err := runner.Run(WithSender(context.Background(), "actual-speaker"), "query_iq_channel",
		`{"question":"test","sender":"forged-user"}`); err == nil {
		t.Fatal("model-selected sender accepted")
	}
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}

func TestPairingChallengeAndRevocationArePrivateApplicationCommands(t *testing.T) {
	calls := 0
	var endpoint string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if len(body) != 1 || body["sender"] != "speaker-a" || r.Header.Get("X-IQ-Channel") != "isolated" {
			t.Error("unexpected sender binding")
		}
		if r.URL.Path == "/api/channel/revoke" {
			_, _ = w.Write([]byte(`{"revoked":true}`))
			return
		}
		_ = json.NewEncoder(w).Encode(linkResponse{Code: strings.Repeat("a", 43), ExpiresAt: time.Now().Add(time.Minute).UnixMilli(),
			Channel: "isolated", LinkURL: endpoint + "/channel/link"})
	}))
	defer server.Close()
	endpoint = server.URL
	client, err := NewClient(Config{DirectEndpoint: server.URL + "/api/channel", RequireDirectAuth: true,
		DirectAPIKey: strings.Repeat("a", 64), LinkingEnabled: true, SourceChannel: "isolated"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	client.client.Transport = server.Client().Transport
	tx := &privateTX{}
	msg := conversation.TextMessage{Speaker: "speaker-a", Channel: "isolated", Text: "/iq link"}
	if handled, err := client.HandleLinkCommand(context.Background(), msg, "bot", tx); !handled || err == nil || calls != 0 {
		t.Fatal("public pairing request accepted")
	}
	msg.Private = true
	if handled, err := client.HandleLinkCommand(context.Background(), msg, "bot", tx); !handled || err != nil {
		t.Fatal(err)
	}
	if tx.speaker != "speaker-a" || !strings.Contains(tx.text, strings.Repeat("a", 43)) {
		t.Fatal("challenge not privately directed")
	}
	msg.Channel = "another-network"
	if _, err := client.HandleLinkCommand(context.Background(), msg, "bot", tx); err == nil {
		t.Fatal("source substitution accepted")
	}
	msg.Channel = "isolated"
	msg.Text = "/iq unlink"
	if _, err := client.HandleLinkCommand(context.Background(), msg, "bot", tx); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || tx.sent != 2 || !strings.Contains(tx.text, "revoked") {
		t.Fatal("revocation not confirmed")
	}
}

func TestPrivateDeliveryRechecksRevocationAndAccountRevision(t *testing.T) {
	revision := "11111111-1111-4111-8111-111111111111"
	authorized := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(linkResponse{Authorized: authorized, Revision: revision})
	}))
	defer server.Close()
	client, err := NewClient(Config{DirectEndpoint: server.URL, RequireDirectAuth: true,
		DirectAPIKey: strings.Repeat("a", 64), LinkingEnabled: true, PersonalEnabled: true, SourceChannel: "isolated"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, _, err := client.AuthorizeSpeaker(context.Background(), "speaker-a")
	if err != nil {
		t.Fatal(err)
	}
	ctx = conversation.WithSpeaker(ctx, "speaker-a")
	tx := &privateTX{}
	guarded := GuardedTransmitter{Client: client, Next: tx}
	if err := guarded.TransmitText(ctx, "private result"); err != nil {
		t.Fatal(err)
	}
	authorized = false
	if err := guarded.TransmitPCM(ctx, []int16{1}, 16000); err == nil {
		t.Fatal("revoked output delivered")
	}
	authorized = true
	revision = "22222222-2222-4222-8222-222222222222"
	if err := guarded.TransmitText(ctx, "old account result"); err == nil {
		t.Fatal("old context delivered to relinked account")
	}
	if tx.sent != 1 {
		t.Fatal("unauthorized delivery")
	}
}
