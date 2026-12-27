package escrow

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/auth/httptransport"
)

const defaultWorkflowsExecutionsEndpoint = "https://workflowexecutions.googleapis.com"

// WorkflowSinkConfig configures a Cloud Workflows execution sink (M7.3).
//
// Delivery guarantee: Cloud Workflows executions do not support a native
// idempotency-key header; delivery is at-least-once. Retcon embeds action_id
// and idempotency_key in the execution argument JSON so the target workflow
// can deduplicate safely.
type WorkflowSinkConfig struct {
	Project  string `json:"project,omitempty"`
	Location string `json:"location,omitempty"`
	Region   string `json:"region,omitempty"` // accepted alias for location
	Workflow string `json:"workflow"`
}

// WorkflowSinkOptions supplies optional runtime dependencies for NewWorkflowSink.
type WorkflowSinkOptions struct {
	DefaultProject string
	DefaultRegion  string
	Endpoint       string       // defaults to https://workflowexecutions.googleapis.com
	Client         *http.Client // defaults to ADC-authenticated client
}

// WorkflowSink triggers Cloud Workflows executions via the Workflow Executions
// v1 REST API. Because Workflows has no native idempotency key, delivery is
// at-least-once with action_id and idempotency_key inside the JSON argument.
type WorkflowSink struct {
	parent   string // projects/<p>/locations/<loc>/workflows/<wf>
	endpoint string

	clientMu sync.Mutex
	client   *http.Client
}

// NewWorkflowSink validates cfg and builds a WorkflowSink.
func NewWorkflowSink(cfg WorkflowSinkConfig, opts WorkflowSinkOptions) (*WorkflowSink, error) {
	parent, err := resolveWorkflowParent(cfg, opts.DefaultProject, opts.DefaultRegion)
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(strings.TrimSpace(opts.Endpoint), "/")
	if endpoint == "" {
		endpoint = defaultWorkflowsExecutionsEndpoint
	}
	return &WorkflowSink{
		parent:   parent,
		endpoint: endpoint,
		client:   opts.Client,
	}, nil
}

type workflowArgument struct {
	ActionID       string          `json:"action_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	ActionType     string          `json:"action_type"`
	StepID         string          `json:"step_id"`
	IncidentID     string          `json:"incident_id,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
}

type createExecutionRequest struct {
	Argument string `json:"argument"`
}

// Send creates one Cloud Workflows execution with req encoded as the JSON
// argument string.
func (s *WorkflowSink) Send(ctx context.Context, req DispatchRequest) error {
	var sentAt *time.Time
	if req.SentAt != nil {
		utc := req.SentAt.UTC()
		sentAt = &utc
	}
	argBytes, err := json.Marshal(workflowArgument{
		ActionID:       req.ActionID,
		IdempotencyKey: req.EffectiveIdempotencyKey(),
		ActionType:     req.ActionType,
		StepID:         req.StepID,
		IncidentID:     req.IncidentID,
		Payload:        req.normalizedPayload(),
		SentAt:         sentAt,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow argument: %w", err)
	}
	body, err := json.Marshal(createExecutionRequest{Argument: string(argBytes)})
	if err != nil {
		return fmt.Errorf("marshal workflow execution request: %w", err)
	}

	httpClient, err := s.httpClient()
	if err != nil {
		return err
	}

	reqURL := fmt.Sprintf("%s/v1/%s/executions", s.endpoint, s.parent)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build workflow execution request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("workflow execution post failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("workflow sink returned status %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (s *WorkflowSink) httpClient() (*http.Client, error) {
	s.clientMu.Lock()
	defer s.clientMu.Unlock()
	if s.client != nil {
		return s.client, nil
	}
	c, err := httptransport.NewClient(&httptransport.Options{
		DetectOpts: &credentials.DetectOptions{
			Scopes: []string{defaultCloudPlatformScope},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create workflow adc client: %w", err)
	}
	c.Timeout = 15 * time.Second
	s.client = c
	return c, nil
}

func resolveWorkflowParent(cfg WorkflowSinkConfig, defaultProject, defaultRegion string) (string, error) {
	wf := strings.TrimSpace(cfg.Workflow)
	if wf == "" {
		return "", fmt.Errorf("workflow sink requires a non-empty workflow")
	}
	if strings.HasPrefix(wf, "projects/") {
		parts := strings.Split(wf, "/")
		if len(parts) != 6 || parts[0] != "projects" || parts[2] != "locations" || parts[4] != "workflows" ||
			parts[1] == "" || parts[3] == "" || parts[5] == "" {
			return "", fmt.Errorf("invalid workflow resource %q", cfg.Workflow)
		}
		return wf, nil
	}
	if strings.Contains(wf, "/") {
		return "", fmt.Errorf("invalid workflow name %q", cfg.Workflow)
	}

	project := strings.TrimSpace(cfg.Project)
	if project == "" {
		project = strings.TrimSpace(defaultProject)
	}
	if project == "" {
		return "", fmt.Errorf("workflow sink %q requires a project", wf)
	}
	location := strings.TrimSpace(cfg.Location)
	if location == "" {
		location = strings.TrimSpace(cfg.Region)
	}
	if location == "" {
		location = strings.TrimSpace(defaultRegion)
	}
	if location == "" {
		return "", fmt.Errorf("workflow sink %q requires a location", wf)
	}
	return fmt.Sprintf("projects/%s/locations/%s/workflows/%s", project, location, wf), nil
}
