package azure

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/foundryiq"
)

func TestLookupRunsWhileFillerIsActive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	err := lookupWithFiller(ctx, 0, func(ctx context.Context) error {
		close(started)
		select {
		case <-release:
			close(finished)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func(ctx context.Context) error {
		select {
		case <-started:
		case <-ctx.Done():
			return ctx.Err()
		}
		close(release)
		select {
		case <-finished:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFastLookupSkipsFillerAndPreservesErrors(t *testing.T) {
	failure := errors.New("lookup failed")
	for _, result := range []error{nil, failure} {
		err := lookupWithFiller(context.Background(), time.Second, func(context.Context) error {
			return result
		}, func(context.Context) error {
			t.Error("fast lookup must not generate filler")
			return nil
		})
		if !errors.Is(err, result) {
			t.Fatalf("error=%v, want %v", err, result)
		}
	}
}

func TestFillerFailureCancelsAndJoinsLookup(t *testing.T) {
	failure := errors.New("audio unavailable")
	stopped := make(chan struct{})
	err := lookupWithFiller(context.Background(), 0, func(ctx context.Context) error {
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	}, func(context.Context) error { return failure })
	if !errors.Is(err, failure) {
		t.Fatalf("error=%v", err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("lookup still running after filler failure")
	}
}

func TestCancellationDuringLookupGrace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	err := lookupWithFiller(ctx, time.Hour, func(ctx context.Context) error {
		cancel()
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	}, func(context.Context) error {
		t.Error("cancelled turn must not generate filler")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
	<-stopped
}

func TestCancelledTurnDoesNotStartLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := lookupWithFiller(ctx, 0, func(context.Context) error {
		t.Error("cancelled turn started a lookup")
		return nil
	}, func(context.Context) error {
		t.Error("cancelled turn started filler")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
}

func TestCancellationDuringFillerJoinsLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	err := lookupWithFiller(ctx, 0, func(ctx context.Context) error {
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	}, func(ctx context.Context) error {
		cancel()
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("lookup still running after cancellation")
	}
}

func TestAudioLookupStartsBeforeFillerCompletesAndPublishesInOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
			_ = json.NewEncoder(w).Encode(map[string]string{
				"id": "lookup-1", "output_text": "grounded procedure evidence",
			})
		case <-r.Context().Done():
		}
	}))
	defer backend.Close()
	client, err := foundryiq.NewClient(foundryiq.Config{DirectEndpoint: backend.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	session, messages := lookupTestSession(t, ctx, foundryiq.NewToolRunner(client))
	session.events <- realtimeEvent{Type: "response.output_audio.delta", Delta: base64.StdEncoding.EncodeToString([]byte{0, 0})}
	session.events <- realtimeEvent{Type: "response.done", Response: json.RawMessage(`{"output":[{"content":[{"transcript":"Standby."}]}]}`)}
	acknowledged := false
	err = session.runAudioFunctionsAndRespond(ctx, []functionCall{{
		Name: "query_foundry_iq_manuals", CallID: "call-1", Arguments: `{"question":"readiness procedure"}`,
	}}, conversation.ToolInterims{Audio: func(ctx context.Context, _ []int16, _ int) error {
		select {
		case <-started:
		case <-ctx.Done():
			return ctx.Err()
		}
		acknowledged = true
		close(release)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !acknowledged {
		t.Fatal("slow lookup did not acknowledge")
	}
	for _, expected := range []string{"response.create", "conversation.item.create", "response.create"} {
		select {
		case message := <-messages:
			if message["type"] != expected {
				t.Fatalf("message=%v, want %s", message["type"], expected)
			}
			if expected == "conversation.item.create" {
				item := message["item"].(map[string]any)
				if item["call_id"] != "call-1" || !strings.Contains(item["output"].(string), "grounded procedure evidence") {
					t.Fatalf("unexpected function output: %v", item)
				}
			}

		case <-ctx.Done():
			t.Fatal("missing Realtime message")
		}
	}
}

func TestFastAudioLookupPublishesAnswerWithoutFiller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "lookup-1", "output_text": "cached evidence"})
	}))
	defer backend.Close()
	client, err := foundryiq.NewClient(foundryiq.Config{DirectEndpoint: backend.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	session, messages := lookupTestSession(t, ctx, foundryiq.NewToolRunner(client))
	err = session.runAudioFunctionsAndRespond(ctx, []functionCall{{
		Name: "query_foundry_iq_manuals", CallID: "call-fast", Arguments: `{"question":"readiness procedure"}`,
	}}, conversation.ToolInterims{Audio: func(context.Context, []int16, int) error {
		t.Error("fast answer should not send filler")
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"conversation.item.create", "response.create"} {
		select {
		case message := <-messages:
			if message["type"] != expected {
				t.Fatalf("message=%v, want %s", message["type"], expected)
			}
		case <-ctx.Done():
			t.Fatal("missing Realtime message")
		}
	}
}

func TestProcedureAudioLookupUsesSelectedSourceWithoutFiller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.URL.Path != "/procedures/responses" || body["retrieval_source"] != "curated_procedures" || len(body) != 2 {
			t.Errorf("unexpected source request: %v", body)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "reference-1", "retrieval_source": "curated_procedures", "output_text": "qualified source evidence"})
	}))
	defer backend.Close()
	client, err := foundryiq.NewClient(foundryiq.Config{DirectEndpoint: backend.URL, ProcedureRetrievalEnabled: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	session, messages := lookupTestSession(t, ctx, foundryiq.NewToolRunner(client))
	err = session.runAudioFunctionsAndRespond(ctx, []functionCall{{
		Name: foundryiq.ProcedureToolName, CallID: "procedure-1", Arguments: `{"question":"What needs checking before scheduling?"}`,
	}}, conversation.ToolInterims{Audio: func(context.Context, []int16, int) error {
		t.Error("fast procedure retrieval should skip filler")
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-messages:
		item, ok := message["item"].(map[string]any)
		if message["type"] != "conversation.item.create" || !ok || !strings.Contains(item["output"].(string), "qualified source evidence") {
			t.Fatalf("procedure evidence not published: %v", message)
		}
	case <-ctx.Done():
		t.Fatal("missing procedure function output")
	}
}

func TestChatSendDoesNotGenerateLookupFiller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, _ := lookupTestSession(t, ctx, nil)
	sent := 0
	err := session.runAudioFunctionsAndRespond(ctx, []functionCall{{
		Name: "send_zello_chat_message", CallID: "chat-1", Arguments: `{"text":"requested detail"}`,
	}}, conversation.ToolInterims{
		Audio: func(context.Context, []int16, int) error {
			t.Error("chat send is not a lookup")
			return nil
		},
		Text: func(_ context.Context, text string) error {
			sent++
			if text != "requested detail" {
				t.Errorf("text=%q", text)
			}
			return nil
		},
	})
	if err != nil || sent != 1 {
		t.Fatalf("error=%v sends=%d", err, sent)
	}
}
