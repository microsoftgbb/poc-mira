package zello

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/metrics"
)

func TestDirectedTextTargetsOriginatingSpeakerAndLegacyStillBroadcasts(t *testing.T) {
	for _, directed := range []bool{true, false} {
		client := NewClient(Config{Channel: "isolated", Username: "new-bot", DirectedReplies: directed}, nil, nil, slog.Default(), &metrics.Metrics{})
		ctx := conversation.WithSpeaker(context.Background(), "alice")
		if err := client.TransmitText(ctx, "answer"); err != nil {
			t.Fatal(err)
		}
		message := (<-client.writes).(SendTextMessageRequest)
		expected := ""
		if directed {
			expected = "alice"
		}
		if message.For != expected {
			t.Fatalf("recipient=%q", message.For)
		}
		wire, _ := json.Marshal(message)
		var decoded map[string]any
		_ = json.Unmarshal(wire, &decoded)
		_, hasFor := decoded["for"]
		if hasFor != directed {
			t.Fatal("wire targeting mismatch")
		}
	}
}

func TestDirectedAudioTargetsOriginatingSpeakerAndRejectsMissingIdentity(t *testing.T) {
	client := NewClient(Config{Channel: "isolated", Username: "new-bot", DirectedReplies: true}, nil, nil, slog.Default(), &metrics.Metrics{})
	if _, err := client.startTransmitStream(context.Background()); err == nil {
		t.Fatal("accepted missing speaker")
	}
	if err := client.TransmitText(context.Background(), "answer"); err == nil {
		t.Fatal("broadcast fallback")
	}
	ctx, cancel := context.WithCancel(conversation.WithSpeaker(context.Background(), "alice"))
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := client.startTransmitStream(ctx); done <- err }()
	request := (<-client.writes).(map[string]any)
	if request["for"] != "alice" {
		t.Fatalf("recipient=%q", request["for"])
	}
	cancel()
	<-done
}

func TestIsolatedProfileIgnoresOtherChannelAndSelfAudioBeforeDecoding(t *testing.T) {
	client := NewClient(Config{Channel: "isolated", Username: "new-bot", DirectedReplies: true}, nil, nil, slog.Default(), &metrics.Metrics{})
	for _, event := range []string{
		`{"command":"on_stream_start","channel":"other","from":"alice","type":"audio","codec":"opus"}`,
		`{"command":"on_stream_start","channel":"isolated","from":"new-bot","type":"audio","codec":"opus"}`,
		`{"command":"on_stream_start","channel":"isolated","from":"","type":"audio","codec":"opus"}`,
	} {
		if err := client.handleText(context.Background(), []byte(event)); err != nil {
			t.Fatal(err)
		}

	}
	if client.rxActive.Load() != 0 {
		t.Fatal("unrelated audio entered the isolated profile")
	}
}

func TestPrivateInboundRequiresZelloRecipientMetadata(t *testing.T) {
	client := NewClient(Config{Channel: "isolated", Username: "bot", PrivateInbound: true, DirectedReplies: true}, nil, nil, slog.Default(), &metrics.Metrics{})
	for _, event := range []string{
		`{"command":"on_text_message","channel":"isolated","from":"speaker","text":"/iq link"}`,
		`{"command":"on_text_message","channel":"isolated","from":"speaker","for":"another-bot","text":"/iq link"}`,
		`{"command":"on_stream_start","channel":"isolated","from":"speaker","type":"audio","codec":"opus"}`,
	} {
		if err := client.handleText(context.Background(), []byte(event)); err != nil {
			t.Fatal(err)
		}
	}
	if len(client.text) != 0 || client.rxActive.Load() != 0 {
		t.Fatal("public traffic reached private mode")
	}
	if err := client.handleText(context.Background(), []byte(`{"command":"on_text_message","channel":"isolated","from":"speaker","for":["bot"],"text":"/iq link"}`)); err != nil {
		t.Fatal(err)
	}
	msg := <-client.text
	if !msg.Private || msg.Speaker != "speaker" {
		t.Fatal("private recipient metadata lost")
	}
}
