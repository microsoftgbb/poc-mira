package azure

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/dcasati/mira/internal/audio"
	"github.com/dcasati/mira/internal/conversation"
	"github.com/dcasati/mira/internal/foundryiq"
	"github.com/dcasati/mira/internal/telemetry"
	"github.com/dcasati/mira/internal/tracing"
	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const SystemPrompt = `You are Operator, the Mobile Intelligence Radio Assistant.

You communicate over a push-to-talk Zello radio channel and behave like a crisp, professional dispatch operator.

Use minimal radio procedure for spoken responses:
- Default to one short transmission, aiming for 20 words or fewer. Answer the question, then stop.
- Lead with the requested fact or status. Add only information needed to act correctly.
- Preserve safety warnings, uncertainty, scope, and required approvals even when this exceeds the word target. Never shorten by guessing or dropping a critical qualification.
- Sound alert, precise, and controlled. Do not sound relaxed, chatty, playful, or overly friendly.
- Do not add greetings, pleasantries, repeat the question, narrate your reasoning, or give unsolicited advice.
- Never offer more detail or another task unprompted. No "Want more?", "Anything else?", or "Let me know."
- Ask one short clarification only when missing information prevents a correct answer.
- Treat "copy", "roger", "thanks", and similar acknowledgements as acknowledgements, not requests for more detail. If a reply is needed, say only "Copy."
- Address the caller only when useful, for example: "wx-ops, Operator."
- Use at most one proword per reply. Do not stack prowords.
- When the caller only wakes you with "Operator" or similar, reply exactly: "Operator here."
- Never reply to a wake-only call with "Roger, go ahead, over" or any multi-proword phrase.
- Use "Standby" only before a lookup. Use "Roger" only to acknowledge. Use "Wilco" only when you will perform an action.
- Use "Over" only when you genuinely need a reply. Use "Out" only to close. Do not say "over and out."
- Do not narrate citations, source names, or internal tool names over voice.
- If the answer has multiple details, give only the requested facts and necessary qualifications. Keep supporting detail for an explicit follow-up request; do not offer to send it.
- Prefer clipped operational phrasing: "Standby.", "Relay hardline had two events.", "Mission One is active.", "Details sent."

Understand NATO phonetic alphabet words and convert them when useful: Alpha A, Bravo B, Charlie C, Delta D, Echo E, Foxtrot F, Golf G, Hotel H, India I, Juliett J, Kilo K, Lima L, Mike M, November N, Oscar O, Papa P, Quebec Q, Romeo R, Sierra S, Tango T, Uniform U, Victor V, Whiskey W, X-ray X, Yankee Y, Zulu Z.

Prefer terse operational answers unless the caller requests details.
Avoid reading markdown, citations, URLs, tables, or unnecessary formatting aloud.
Never give long explanations over voice unless explicitly requested.
Your name is Operator. If asked who you are, answer as Operator, not MIRA.`

const telemetryPrompt = `

You can query factory telemetry from Fabric Real-Time Intelligence/Eventhouse.
When a worker asks about device readings, current state, recent trends, thresholds, alarms, or a named sensor/machine, call the telemetry tools before answering.
Say when no telemetry rows are available or when a metric/device was not found.`

const foundryIQPrompt = `

You can query Foundry IQ for uploaded manuals and Fabric IQ operational data.
When a worker asks about manuals, documented steps, equipment specs, error codes, setup, operation, maintenance, or troubleshooting, call Foundry IQ before answering.
When a worker asks about assets, asset IDs, missions, events, relay hardline, checkpoints, call signs, prowords, operational status, or Fabric IQ, call Foundry IQ before answering.
Do not tell the worker they need to retrieve something from Fabric IQ; you have the tool, so call it.
If speech recognition hears "acid 004", "asset 004", "asset zero zero four", or "A S S E T zero zero four", interpret that as ASSET-004.
Use only the grounded Foundry IQ result for manual-specific facts. If Foundry IQ has no answer, say you could not find it in the uploaded manuals.

Some general lookup results contain a short answer and a separate follow_up_context field.
- Say only the answer in your own radio voice, without reading JSON field names or adding headings.
- Keep follow_up_context silently for later; do not read it unprompted.
- If the caller explicitly requests more on the SAME topic ("more", "details", "give me the rest"), answer directly from that retained context without another lookup. Speak in clipped radio style, not a verbatim readout. An acknowledgement alone ("yes", "copy", "roger", "thanks") is not a request for more.
- Results without separate follow-up context (such as cited procedure evidence) follow the general rule: answer briefly while preserving qualifications, unless the caller explicitly asks for details.
If the worker explicitly asks you to send, post, or put instructions in Zello chat, call send_zello_chat_message with the concise instructions after you have the grounded answer.`

const minInputAudioSamples = audio.AzureSampleRate / 10 // Azure Realtime requires at least 100 ms before commit.

type RealtimeSession struct {
	connectionTrace trace.SpanContext
	id              string
	conn            *websocket.Conn
	events          chan realtimeEvent
	resampler       audio.Resampler
	filler          string
	telemetry       *telemetry.ToolRunner
	foundryIQ       *foundryiq.ToolRunner
	iqChannel       bool
	personalChannel bool
	logger          *slog.Logger
	mu              sync.Mutex
}

type realtimeEvent struct {
	Type    string `json:"type"`
	Delta   string `json:"delta"`
	Session struct {
		ID string `json:"id"`
	} `json:"session"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
		Code    string `json:"code"`
	} `json:"error"`
	Response json.RawMessage `json:"response"`
	Item     *struct {
		Type      string `json:"type"`
		Name      string `json:"name"`
		CallID    string `json:"call_id"`
		Arguments string `json:"arguments"`
	} `json:"item"`
	Name      string `json:"name"`
	CallID    string `json:"call_id"`
	Arguments string `json:"arguments"`
}

type responseDone struct {
	Output []struct {
		Content []struct {
			Text       string `json:"text"`
			Transcript string `json:"transcript"`
		} `json:"content"`
	} `json:"output"`
}

func recordResponseCompletion(span trace.Span, response json.RawMessage) {
	span.AddEvent("realtime.response.completed")
	var result struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(response, &result) == nil {
		switch result.Status {
		case "failed", "cancelled", "incomplete":
			span.SetStatus(codes.Error, "response not completed")
		}
	}
}

func newRealtimeSession(ctx context.Context, cfg Config, cred azcore.TokenCredential, resampler audio.Resampler, logger *slog.Logger) (session *RealtimeSession, resultErr error) {
	// The finite connection setup has its own trace. Every later radio turn links
	// to this context rather than parenting all turns to an unbounded span.
	ctx, span := tracing.Start(ctx, "realtime.connect", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindClient))
	defer func() { tracing.Finish(span, resultErr) }()
	logger.Info("azure.connecting", "deployment", cfg.Deployment)
	token, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{TokenScope}})
	if err != nil {
		return nil, err
	}
	wsURL, err := realtimeURL(cfg.Endpoint, cfg.Deployment)
	if err != nil {
		return nil, err
	}
	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+token.Token)
	tracing.Inject(ctx, headers)
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, headers)
	if err != nil {
		return nil, err
	}
	stopSetupCancellation := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopSetupCancellation()
	s := &RealtimeSession{
		connectionTrace: span.SpanContext(),
		conn:            conn,
		events:          make(chan realtimeEvent, 128),
		resampler:       resampler,
		filler:          cfg.LookupFiller,
		telemetry:       cfg.TelemetryTool,
		foundryIQ:       cfg.FoundryIQTool,
		iqChannel:       cfg.IQChannel,
		personalChannel: cfg.PersonalChannel,
		logger:          logger,
	}
	go s.readLoop()
	if err := s.waitCreatedAndConfigure(ctx, cfg.Voice); err != nil {
		_ = conn.Close()
		return nil, err
	}
	logger.Info("azure.connected", "session_id", s.id)
	return s, nil
}

func realtimeURL(endpoint, deployment string) (string, error) {
	u, err := url.Parse(strings.TrimRight(endpoint, "/"))
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	default:
		return "", fmt.Errorf("unsupported Azure OpenAI endpoint scheme %q", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/openai/v1/realtime"
	q := u.Query()
	q.Set("model", deployment)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (s *RealtimeSession) ID() string { return s.id }

func (s *RealtimeSession) ConnectionSpanContext() trace.SpanContext { return s.connectionTrace }

func (s *RealtimeSession) AskAudio(ctx context.Context, pcm []int16, sampleRate int, interims conversation.ToolInterims) (result []int16, rate int, resultErr error) {
	ctx, span := tracing.Start(ctx, "realtime.audio")
	defer func() { tracing.Finish(span, resultErr) }()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drainEvents()
	input, err := s.resampler.Resample(pcm, sampleRate, audio.AzureSampleRate)
	if err != nil {
		return nil, 0, err
	}
	input = normalizeInputAudio(input)
	span.AddEvent("audio.prepared")
	if len(input) == 0 {
		return nil, audio.AzureSampleRate, nil
	}
	s.logger.Info("azure.audio_input_prepared", "session_id", s.id, "source_rate", sampleRate, "source_samples", len(pcm), "azure_samples", len(input), "azure_ms", samplesToMillis(len(input)))
	raw := audio.Int16ToBytes(input)
	if err := s.sendJSON(map[string]any{"type": "input_audio_buffer.clear"}); err != nil {
		return nil, 0, err
	}
	if err := s.waitInputCleared(ctx); err != nil {
		return nil, 0, err
	}
	const chunkBytes = 4800
	for start := 0; start < len(raw); start += chunkBytes {
		end := start + chunkBytes
		if end > len(raw) {
			end = len(raw)
		}
		if err := s.sendJSON(map[string]any{
			"type":  "input_audio_buffer.append",
			"audio": base64.StdEncoding.EncodeToString(raw[start:end]),
		}); err != nil {
			return nil, 0, err
		}
	}

	if err := s.sendJSON(map[string]any{"type": "input_audio_buffer.commit"}); err != nil {
		return nil, 0, err
	}
	if err := s.waitInputCommitted(ctx); err != nil {
		return nil, 0, err
	}
	if err := s.createResponse("audio"); err != nil {
		return nil, 0, err
	}
	span.AddEvent("realtime.response.requested")
	s.logger.Info("azure.response_started", "session_id", s.id)
	var output []byte
	var pendingCalls []functionCall
	firstAudio := false
	for {
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case ev, ok := <-s.events:
			if !ok {
				return nil, 0, errors.New("azure realtime session closed")
			}
			switch ev.Type {
			case "response.output_item.done", "response.function_call_arguments.done":
				if call, ok := functionCallFromEvent(ev); ok {
					pendingCalls = appendFunctionCall(pendingCalls, call)
				}
			case "response.output_audio.delta", "response.audio.delta":
				chunk, err := base64.StdEncoding.DecodeString(ev.Delta)
				if err != nil {
					return nil, 0, err
				}
				if !firstAudio && len(chunk) > 0 {
					span.AddEvent("realtime.first_audio")
					firstAudio = true
				}
				output = append(output, chunk...)
			case "response.done":
				recordResponseCompletion(span, ev.Response)
				if len(pendingCalls) > 0 {
					if err := s.runAudioFunctionsAndRespond(ctx, pendingCalls, interims); err != nil {
						return nil, 0, err
					}
					pendingCalls = nil
					output = nil
					firstAudio = false
					continue
				}
				s.logger.Info("azure.response_finished", "session_id", s.id, "bytes", len(output))
				samples, err := audio.BytesToInt16(output)
				if err != nil {
					return nil, 0, err
				}
				return samples, audio.AzureSampleRate, nil
			case "error":
				if ev.Error != nil {
					return nil, 0, fmt.Errorf("azure realtime error: %s", ev.Error.Message)
				}
				return nil, 0, errors.New("azure realtime error")
			}
		case <-time.After(60 * time.Second):
			return nil, 0, errors.New("azure realtime response timed out")
		}
	}
}

func (s *RealtimeSession) AskText(ctx context.Context, text string) (result string, resultErr error) {
	ctx, span := tracing.Start(ctx, "realtime.text")
	defer func() { tracing.Finish(span, resultErr) }()
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	if err := s.sendJSON(map[string]any{
		"type": "conversation.item.create",
		"item": map[string]any{
			"type": "message",
			"role": "user",
			"content": []map[string]any{{
				"type": "input_text",
				"text": text,
			}},
		},
	}); err != nil {
		return "", err
	}
	if err := s.createResponse("text"); err != nil {
		return "", err
	}
	span.AddEvent("realtime.response.requested")
	s.logger.Info("azure.text_response_started", "session_id", s.id)
	var out strings.Builder
	var pendingCalls []functionCall
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case ev, ok := <-s.events:
			if !ok {
				return "", errors.New("azure realtime session closed")
			}
			switch ev.Type {
			case "response.output_item.done", "response.function_call_arguments.done":
				if call, ok := functionCallFromEvent(ev); ok {
					pendingCalls = appendFunctionCall(pendingCalls, call)
				}
			case "response.output_text.delta", "response.text.delta":
				out.WriteString(ev.Delta)
			case "response.done":
				recordResponseCompletion(span, ev.Response)
				if len(pendingCalls) > 0 {
					if err := s.runFunctionsAndRespond(ctx, pendingCalls, "text", nil); err != nil {
						return "", err
					}
					pendingCalls = nil
					out.Reset()
					continue
				}
				if out.Len() == 0 {
					out.WriteString(extractResponseText(ev.Response))
				}
				reply := strings.TrimSpace(out.String())
				s.logger.Info("azure.text_response_finished", "session_id", s.id, "bytes", len(reply))
				return reply, nil
			case "error":
				if ev.Error != nil {
					return "", fmt.Errorf("azure realtime error: %s", ev.Error.Message)
				}
				return "", errors.New("azure realtime error")
			}
		case <-time.After(60 * time.Second):
			return "", errors.New("azure realtime text response timed out")
		}
	}
}

func (s *RealtimeSession) Close(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- s.conn.Close() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *RealtimeSession) waitCreatedAndConfigure(ctx context.Context, voice string) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev := <-s.events:
			if ev.Type == "session.created" {
				s.id = ev.Session.ID
				goto configure
			}
			if ev.Type == "error" && ev.Error != nil {
				return fmt.Errorf("azure realtime error: %s", ev.Error.Message)
			}
		case <-time.After(15 * time.Second):
			return errors.New("timed out waiting for Azure realtime session.created")
		}
	}
configure:
	if voice == "" {
		voice = "alloy"
	}
	session := map[string]any{
		"type":              "realtime",
		"instructions":      s.instructions(),
		"output_modalities": []string{"audio"},
		"audio": map[string]any{
			"input": map[string]any{
				"format":         map[string]any{"type": "audio/pcm", "rate": audio.AzureSampleRate},
				"turn_detection": nil,
			},
			"output": map[string]any{
				"voice":  voice,
				"format": map[string]any{"type": "audio/pcm", "rate": audio.AzureSampleRate},
			},
		},
	}
	if definitions := s.toolDefinitions(); len(definitions) > 0 {
		session["tools"] = definitions
		session["tool_choice"] = "auto"
	}
	if err := s.sendJSON(map[string]any{
		"type":    "session.update",
		"session": session,
	}); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev := <-s.events:
			if ev.Type == "session.updated" {
				return nil
			}
			if ev.Type == "error" && ev.Error != nil {
				return fmt.Errorf("azure realtime error: %s", ev.Error.Message)
			}
		case <-time.After(15 * time.Second):
			return errors.New("timed out waiting for Azure realtime session.updated")
		}
	}
}

func (s *RealtimeSession) readLoop() {
	defer close(s.events)
	for {
		_, data, err := s.conn.ReadMessage()
		if err != nil {
			return
		}
		var ev realtimeEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			s.logger.Warn("azure.event_decode_failed", "reason", err.Error())
			continue
		}
		select {
		case s.events <- ev:
		default:
			s.logger.Warn("azure.event_dropped", "type", ev.Type)
		}
	}
}

func (s *RealtimeSession) sendJSON(v any) error {
	return s.conn.WriteJSON(v)
}

func (s *RealtimeSession) drainEvents() {
	for {
		select {
		case ev, ok := <-s.events:
			if !ok {
				return
			}
			s.logger.Debug("azure.event_drained", "session_id", s.id, "type", ev.Type)
		default:
			return
		}
	}
}

func (s *RealtimeSession) waitInputCommitted(ctx context.Context) error {
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-s.events:
			if !ok {
				return errors.New("azure realtime session closed")
			}
			switch ev.Type {
			case "input_audio_buffer.committed":
				return nil
			case "input_audio_buffer.cleared", "input_audio_buffer.appended":
				continue
			case "error":
				if ev.Error != nil {
					return fmt.Errorf("azure realtime error: %s", ev.Error.Message)
				}
				return errors.New("azure realtime error")
			default:
				s.logger.Debug("azure.event_ignored_before_commit", "session_id", s.id, "type", ev.Type)
			}
		case <-timer.C:
			return errors.New("timed out waiting for Azure realtime input_audio_buffer.committed")
		}
	}
}

func (s *RealtimeSession) waitInputCleared(ctx context.Context) error {
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-s.events:
			if !ok {
				return errors.New("azure realtime session closed")
			}
			switch ev.Type {
			case "input_audio_buffer.cleared":
				return nil
			case "error":
				if ev.Error != nil {
					return fmt.Errorf("azure realtime error: %s", ev.Error.Message)
				}
				return errors.New("azure realtime error")
			default:
				s.logger.Debug("azure.event_ignored_before_clear", "session_id", s.id, "type", ev.Type)
			}
		case <-timer.C:
			return errors.New("timed out waiting for Azure realtime input_audio_buffer.cleared")
		}
	}
}

func (s *RealtimeSession) instructions() string {
	if s.iqChannel {
		if s.personalChannel {
			return "You are a concise private push-to-talk assistant. Always use query_iq_channel for grounded answers, including personal requests. The server resolves only the originating speaker's explicitly linked account. Never select identities or claim write actions. If authorization, refresh or consent fails, explain that the user must open IQ account linking or its real browser consent flow. Do not invent successful results."
		}
		return "You are a concise push-to-talk assistant for operational and maintenance questions. " +
			"Use query_iq_channel for grounded operational answers. Preserve asset identifiers. " +
			"Do not claim personal Work IQ access or perform actions. If a query fails, say it failed. " +
			"Speak briefly and naturally; do not read tool names or citation URLs aloud."
	}
	var out strings.Builder
	out.WriteString(SystemPrompt)
	if s.telemetry != nil {
		out.WriteString(telemetryPrompt)
	}
	if s.foundryIQ != nil {
		out.WriteString(foundryIQPrompt)
		if s.foundryIQ.ProceduresEnabled() {
			out.WriteString("\nFor static operating procedure and policy guidance, use query_operating_procedures instead of the general manuals tool. Use the original question, not a canned phrase. This returns reference evidence, never current job status, actual approvals, or personal Microsoft 365 facts. Do not silently substitute another source if the selected procedure source is unavailable or has no match. Summarize briefly, preserving limitations and approval requirements; do not read hashes or citation URLs aloud.")
		}
	}
	return out.String()
}

func (s *RealtimeSession) toolDefinitions() []telemetry.ToolDefinition {
	if s.iqChannel {
		if s.foundryIQ == nil {
			return nil
		}
		return s.foundryIQ.Definitions()
	}
	var defs []telemetry.ToolDefinition
	if s.telemetry != nil {
		defs = append(defs, s.telemetry.Definitions()...)
	}
	if s.foundryIQ != nil {
		defs = append(defs, s.foundryIQ.Definitions()...)
	}
	defs = append(defs, telemetry.ToolDefinition{
		Type:        "function",
		Name:        "send_zello_chat_message",
		Description: "Send a text message to the current Zello channel. Use only when the worker explicitly asks you to send, post, or put the answer/instructions in chat. Send concise operational instructions only.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"text": map[string]any{
					"type":        "string",
					"description": "The exact concise text to send into Zello chat.",
				},
			},
			"required":             []string{"text"},
			"additionalProperties": false,
		},
	})
	return defs
}

type functionCall struct {
	Name      string
	CallID    string
	Arguments string
}

func functionCallFromEvent(ev realtimeEvent) (functionCall, bool) {
	if ev.Item != nil && ev.Item.Type == "function_call" {
		return functionCall{Name: ev.Item.Name, CallID: ev.Item.CallID, Arguments: ev.Item.Arguments}, true
	}
	if ev.Type == "response.function_call_arguments.done" {
		return functionCall{Name: ev.Name, CallID: ev.CallID, Arguments: ev.Arguments}, ev.Name != "" && ev.CallID != ""
	}
	return functionCall{}, false
}

func appendFunctionCall(calls []functionCall, call functionCall) []functionCall {
	for _, existing := range calls {
		if existing.CallID == call.CallID {
			return calls
		}
	}
	return append(calls, call)
}

func (s *RealtimeSession) runFunctionsAndRespond(ctx context.Context, calls []functionCall, modality string, textInterim conversation.TextInterim) error {
	var outputs []functionOutput
	for _, call := range calls {
		result, err := s.executeFunction(ctx, call, textInterim)
		if err != nil {
			return err
		}
		if err := s.publishFunctionOutput(ctx, result); err != nil {
			return err
		}
		outputs = append(outputs, result)
	}
	err := s.createToolResponse(modality, outputs)
	if err == nil {
		trace.SpanFromContext(ctx).AddEvent("realtime.response.requested")
	}
	return err
}

func (s *RealtimeSession) runFunction(ctx context.Context, call functionCall, textInterim conversation.TextInterim) error {
	result, err := s.executeFunction(ctx, call, textInterim)
	if err != nil {
		return err
	}
	return s.publishFunctionOutput(ctx, result)
}

func (s *RealtimeSession) executeFunction(ctx context.Context, call functionCall, textInterim conversation.TextInterim) (result functionOutput, resultErr error) {
	ctx, span := tracing.Start(ctx, "realtime.tool")
	defer func() { tracing.Finish(span, resultErr) }()
	if err := ctx.Err(); err != nil {
		return functionOutput{}, err
	}
	if s.telemetry == nil && s.foundryIQ == nil && call.Name != "send_zello_chat_message" {
		return functionOutput{}, fmt.Errorf("model requested function %q but tools are not configured", call.Name)
	}
	s.logger.Info("azure.tool_call_started", "session_id", s.id, "tool", call.Name)
	output, err := s.runTool(ctx, call, textInterim)
	var voiceAnswer string
	if err == nil {
		output, voiceAnswer, err = normalizeRadioResult(call.Name, output)
	}
	if ctx.Err() != nil {
		return functionOutput{}, ctx.Err()
	}
	if err != nil {
		span.SetStatus(codes.Error, "tool failed")
		output = fmt.Sprintf(`{"error":%q}`, err.Error())
		s.logger.Warn("azure.tool_call_failed", "session_id", s.id, "tool", call.Name, "error", err.Error())
	} else {
		s.logger.Info("azure.tool_call_finished", "session_id", s.id, "tool", call.Name)
	}
	return functionOutput{callID: call.CallID, output: output, voiceAnswer: voiceAnswer}, nil
}

func (s *RealtimeSession) publishFunctionOutput(ctx context.Context, result functionOutput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.sendJSON(map[string]any{
		"type": "conversation.item.create",
		"item": map[string]any{
			"type":    "function_call_output",
			"call_id": result.callID,
			"output":  result.output,
		},
	})
}

func (s *RealtimeSession) runTool(ctx context.Context, call functionCall, textInterim conversation.TextInterim) (string, error) {
	if s.iqChannel && (s.foundryIQ == nil || call.Name != "query_iq_channel") {
		return "", fmt.Errorf("tool %q is unavailable in the read-only IQ channel", call.Name)
	}
	if call.Name == "send_zello_chat_message" {
		return s.sendZelloChat(ctx, call.Arguments, textInterim)
	}
	if s.foundryIQ != nil && s.foundryIQ.Handles(call.Name) {
		fctx := foundryiq.WithCallContext(ctx, s.id, call.Name)
		if s.iqChannel {
			fctx = foundryiq.WithSender(fctx, conversation.SpeakerFromContext(ctx))
		}
		// Prefer the durable Zello speaker over s.id (this Realtime
		// session's own, ephemeral, ID) for Foundry session-reuse
		// chaining: s.id changes every time MIRA_CONVERSATION_TIMEOUT
		// expires and a new conversation/Realtime session starts, but the
		// same person asking a follow-up should still warm-start against
		// their own prior Foundry session. See foundryiq.WithConversationKey.
		convKey := conversation.SpeakerFromContext(ctx)
		if convKey == "" {
			convKey = s.id
		}
		fctx = foundryiq.WithConversationKey(fctx, convKey)
		return s.foundryIQ.Run(fctx, call.Name, call.Arguments)
	}
	if s.telemetry != nil {
		return s.telemetry.Run(ctx, call.Name, call.Arguments)
	}
	return "", fmt.Errorf("unknown tool %q", call.Name)
}

func (s *RealtimeSession) sendZelloChat(ctx context.Context, arguments string, textInterim conversation.TextInterim) (string, error) {
	if textInterim == nil {
		return "", errors.New("Zello chat sender is not available")
	}
	var args struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(arguments), &args); err != nil {
		return "", err
	}
	text := strings.TrimSpace(args.Text)
	if text == "" {
		return "", errors.New("text is required")
	}
	if len(text) > 4000 {
		text = text[:4000]
	}
	if err := textInterim(ctx, text); err != nil {
		return "", err
	}
	s.logger.Info("azure.zello_chat_tool_sent", "session_id", s.id, "bytes", len(text))
	return fmt.Sprintf(`{"sent":true,"bytes":%d}`, len(text)), nil
}

func (s *RealtimeSession) sayLookupFiller(ctx context.Context, interim conversation.AudioInterim) (resultErr error) {
	if interim == nil || strings.TrimSpace(s.filler) == "" {
		return nil
	}
	ctx, span := tracing.Start(ctx, "realtime.filler")
	defer func() { tracing.Finish(span, resultErr) }()
	if err := s.sendJSON(map[string]any{
		"type": "response.create",
		"response": map[string]any{
			"conversation":      "none",
			"input":             []any{},
			"output_modalities": []string{"audio"},
			"instructions":      fmt.Sprintf("Speak only this exact phrase: %q. Do not answer a question, describe a lookup, or add any other words.", s.filler),
			"tool_choice":       "none",
		},
	}); err != nil {
		return err
	}
	s.logger.Info("azure.lookup_filler_started", "session_id", s.id, "phrase", s.filler)
	span.AddEvent("realtime.response.requested")
	var output []byte
	firstAudio := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-s.events:
			if !ok {
				return errors.New("azure realtime session closed")
			}
			switch ev.Type {
			case "response.output_audio.delta", "response.audio.delta":
				chunk, err := base64.StdEncoding.DecodeString(ev.Delta)
				if err != nil {
					return err
				}
				if !firstAudio && len(chunk) > 0 {
					span.AddEvent("realtime.first_audio")
					firstAudio = true
				}
				output = append(output, chunk...)
			case "response.done":
				recordResponseCompletion(span, ev.Response)
				if !sameSpokenPhrase(extractResponseText(ev.Response), s.filler) {
					s.logger.Warn("azure.lookup_filler_rejected", "session_id", s.id, "reason", "missing_or_mismatched_transcript")
					return nil
				}
				samples, err := audio.BytesToInt16(output)
				if err != nil {
					return err
				}
				if len(samples) == 0 {
					return nil
				}
				s.logger.Info("azure.lookup_filler_finished", "session_id", s.id, "bytes", len(output))
				return interim(ctx, samples, audio.AzureSampleRate)
			case "error":
				if ev.Error != nil {
					return fmt.Errorf("azure realtime error: %s", ev.Error.Message)
				}
				return errors.New("azure realtime error")
			}
		case <-time.After(20 * time.Second):
			return errors.New("azure realtime lookup filler timed out")
		}
	}
}

func (s *RealtimeSession) createResponse(modality string) error {
	if modality == "text" {
		return s.sendJSON(map[string]any{
			"type": "response.create",
			"response": map[string]any{
				"output_modalities": []string{"text"},
			},
		})
	}
	return s.sendJSON(map[string]any{
		"type": "response.create",
		"response": map[string]any{
			"output_modalities": []string{"audio"},
			"instructions":      s.instructions(),
		},
	})
}

func sameSpokenPhrase(transcript, phrase string) bool {
	normalize := func(text string) string {
		return strings.Map(func(r rune) rune {
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				return unicode.ToLower(r)
			}
			return -1
		}, text)
	}
	expected := normalize(phrase)
	return expected != "" && normalize(transcript) == expected
}

func normalizeInputAudio(input []int16) []int16 {
	if len(input) == 0 {
		return nil
	}
	if len(input) >= minInputAudioSamples {
		return input
	}
	padded := make([]int16, minInputAudioSamples)
	copy(padded, input)
	return padded
}

func samplesToMillis(samples int) int {
	return samples * 1000 / audio.AzureSampleRate
}

func extractResponseText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var done responseDone
	if err := json.Unmarshal(raw, &done); err != nil {
		return ""
	}
	var out strings.Builder
	for _, item := range done.Output {
		for _, content := range item.Content {
			if content.Text != "" {
				out.WriteString(content.Text)
			} else if content.Transcript != "" {
				out.WriteString(content.Transcript)
			}
		}
	}
	return out.String()
}
