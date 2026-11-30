package foundryiq

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/dcasati/mira/internal/telemetry"
)

type ToolRunner struct {
	client  *Client
	channel bool
}

const ProcedureToolName = "query_operating_procedures"

func (r *ToolRunner) ProceduresEnabled() bool {
	return r != nil && !r.channel && r.client.cfg.ProcedureRetrievalEnabled
}

func (r *ToolRunner) Handles(name string) bool {
	return r != nil && (name == r.ToolName() || (r.ProceduresEnabled() && name == ProcedureToolName))
}

func NewChannelToolRunner(client *Client) *ToolRunner {
	if client == nil {
		return nil
	}
	return &ToolRunner{client: client, channel: true}
}

func (r *ToolRunner) ToolName() string {
	if r != nil && r.channel {
		return "query_iq_channel"
	}
	return "query_foundry_iq_manuals"
}

func NewToolRunner(client *Client) *ToolRunner {
	if client == nil {
		return nil
	}
	return &ToolRunner{client: client}
}

func (r *ToolRunner) Definitions() []telemetry.ToolDefinition {
	if r == nil {
		return nil
	}
	definitions := []telemetry.ToolDefinition{
		{
			Type:        "function",
			Name:        "query_foundry_iq_manuals",
			Description: "Query Foundry IQ for answers grounded in uploaded manuals and Fabric IQ operational data. Use for manual/procedure questions and for Fabric IQ questions about missions, assets, events, call signs, prowords, relay hardline, checkpoints, or operational status.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"question": map[string]any{
						"type":        "string",
						"description": "The worker's question to answer using Foundry IQ grounding. Preserve exact asset IDs, mission IDs, call signs, and requested source such as Fabric IQ.",
					},
				},
				"required":             []string{"question"},
				"additionalProperties": false,
			},
		},
	}
	if r.channel {
		definitions[0].Name = r.ToolName()
		definitions[0].Description = "Read-only operational questions grounded by the configured IQ Accelerator pack. No personal Work IQ, telemetry/actuation, or write actions."
		definitions[0].Parameters["properties"] = map[string]any{
			"question": map[string]any{"type": "string", "description": "The operational or maintenance question, preserving asset identifiers."},
		}
		if r.client.cfg.PersonalEnabled {
			definitions[0].Description = "Read-only IQ queries using the originating speaker's explicitly linked account. Personal access fails without that link. No write actions."
		}
	}
	if r.ProceduresEnabled() {
		definitions = append(definitions, telemetry.ToolDefinition{
			Type:        "function",
			Name:        ProcedureToolName,
			Description: "Search the configured curated operating procedures and policies for reference guidance, requirements, and approval rules. Use for static procedure questions, not current work-order status, actual approvals, emails, Teams messages, or personal facts. Returns cited source sections, not authorization to perform field work. An unavailable source or no match is not permission to silently substitute another source.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"question": map[string]any{
						"type":        "string",
						"description": "The full procedure question, preserving the organization, identifiers, and qualifications.",
					},
				},
				"required":             []string{"question"},
				"additionalProperties": false,
			},
		})
	}
	return definitions
}

// Run preserves the question and the tool's selected source authority.
func (r *ToolRunner) Run(ctx context.Context, name, arguments string) (string, error) {
	if r == nil {
		return "", fmt.Errorf("Foundry IQ tools are not configured")
	}
	if !r.Handles(name) {
		return "", fmt.Errorf("unknown Foundry IQ tool %q", name)
	}
	var args struct {
		Question string `json:"question"`
	}
	decoder := json.NewDecoder(bytes.NewBufferString(arguments))
	if r.channel || name == ProcedureToolName {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(&args); err != nil {
		return "", err
	}
	if name == ProcedureToolName {
		if err := decoder.Decode(&struct{}{}); err != io.EOF {
			return "", fmt.Errorf("procedure arguments must contain a single JSON object")
		}
	}
	queryCtx, cancel := TimeoutContext(ctx)
	defer cancel()
	var result QueryResult
	var err error
	if name == ProcedureToolName {
		result, err = r.client.QueryProcedure(queryCtx, args.Question)
	} else {
		result, err = r.client.Query(queryCtx, args.Question)
	}
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
