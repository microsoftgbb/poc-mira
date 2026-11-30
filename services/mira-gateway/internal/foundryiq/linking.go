package foundryiq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/dcasati/mira/internal/conversation"
)

type senderKey struct{}
type revisionKey struct{}

func WithSender(ctx context.Context, speaker string) context.Context {
	return context.WithValue(ctx, senderKey{}, speaker)
}
func senderFromContext(ctx context.Context) string {
	value, _ := ctx.Value(senderKey{}).(string)
	return value
}
func validSender(speaker string) error {
	if speaker == "" || len(speaker) > 128 || strings.ContainsAny(speaker, " \t\r\n") {
		return errors.New("private request requires its actual originating speaker")
	}
	return nil
}

type linkResponse struct {
	Code       string `json:"code"`
	ExpiresAt  int64  `json:"expires_at"`
	LinkURL    string `json:"link_url"`
	Channel    string `json:"channel"`
	Revoked    bool   `json:"revoked"`
	Authorized bool   `json:"authorized"`
	Revision   string `json:"link_revision"`
}

func (c *Client) linkRequest(ctx context.Context, action, speaker string) (linkResponse, error) {
	if !c.cfg.LinkingEnabled || !c.cfg.RequireDirectAuth {
		return linkResponse{}, errors.New("account linking is not enabled")
	}
	if err := validSender(speaker); err != nil {
		return linkResponse{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	body, _ := json.Marshal(map[string]string{"sender": speaker})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.DirectEndpoint+"/"+action, bytes.NewReader(body))
	if err != nil {
		return linkResponse{}, errors.New("invalid account-linking endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.DirectAPIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-IQ-Channel", c.cfg.SourceChannel)
	resp, err := c.client.Do(req)
	if err != nil {
		return linkResponse{}, errors.New("account-linking service unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return linkResponse{}, fmt.Errorf("account-linking request rejected (status %d); link or reauthenticate in IQ", resp.StatusCode)
	}
	var result linkResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&result); err != nil {
		return linkResponse{}, errors.New("invalid account-linking response")
	}
	return result, nil
}

// Pairing and revocation are application commands, never model tools or model arguments.
func (c *Client) HandleLinkCommand(ctx context.Context, msg conversation.TextMessage, bot string, tx conversation.Transmitter) (bool, error) {
	command := strings.ToLower(strings.TrimSpace(msg.Text))
	if !c.cfg.LinkingEnabled || (command != "/iq link" && command != "/iq unlink") {
		return false, nil
	}
	if msg.Channel != c.cfg.SourceChannel || msg.Speaker == bot || !msg.Private {
		return true, errors.New("pairing commands require a private message from the originating account")
	}
	action := "pairing"
	if command == "/iq unlink" {
		action = "revoke"
	}
	result, err := c.linkRequest(ctx, action, msg.Speaker)
	if err != nil {
		return true, err
	}
	message := "Your IQ account link was revoked. No personal requests will be authorized until you link again."
	if action == "revoke" {
		if !result.Revoked {
			return true, errors.New("revocation was not confirmed")
		}
	} else {
		link, parseErr := url.Parse(result.LinkURL)
		base, _ := url.Parse(c.cfg.DirectEndpoint)
		if parseErr != nil || link.Scheme != "https" || link.Host != base.Host || link.User != nil ||
			link.Path != "/channel/link" || link.RawQuery != "" || link.Fragment != "" ||
			result.Channel != c.cfg.SourceChannel || !regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`).MatchString(result.Code) ||
			result.ExpiresAt <= time.Now().UnixMilli() {
			return true, errors.New("invalid private pairing challenge")
		}
		message = "Open " + result.LinkURL + " and enter this one-time code: " + result.Code +
			". Review the source, channel, speaker and signed-in account before confirming. The code expires in five minutes."
	}
	return true, tx.TransmitText(conversation.WithSpeaker(ctx, msg.Speaker), message)
}

func (c *Client) AuthorizeSpeaker(ctx context.Context, speaker string) (context.Context, string, error) {
	if !c.cfg.PersonalEnabled {
		return ctx, "", nil
	}
	result, err := c.linkRequest(ctx, "authorize", speaker)
	if err != nil {
		return ctx, "", err
	}
	if !result.Authorized || !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(result.Revision) {
		return ctx, "", errors.New("speaker is not linked")
	}
	return context.WithValue(ctx, revisionKey{}, result.Revision), result.Revision, nil
}

// Recheck before delivery as well as before entering Realtime. Never deliver old
// conversational content after revocation or a new account replaces the link.
type GuardedTransmitter struct {
	Client *Client
	Next   conversation.Transmitter
}

func (g GuardedTransmitter) check(ctx context.Context) error {
	expected, _ := ctx.Value(revisionKey{}).(string)
	_, observed, err := g.Client.AuthorizeSpeaker(ctx, conversation.SpeakerFromContext(ctx))
	if err != nil {
		return err
	}
	if expected == "" || expected != observed {
		return errors.New("account link changed; start a new turn")
	}
	return nil
}
func (g GuardedTransmitter) TransmitPCM(ctx context.Context, pcm []int16, sampleRate int) error {
	if err := g.check(ctx); err != nil {
		return err
	}
	return g.Next.TransmitPCM(ctx, pcm, sampleRate)
}
func (g GuardedTransmitter) TransmitText(ctx context.Context, text string) error {
	if err := g.check(ctx); err != nil {
		return err
	}
	return g.Next.TransmitText(ctx, text)
}
