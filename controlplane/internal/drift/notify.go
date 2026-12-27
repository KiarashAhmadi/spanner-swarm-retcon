package drift

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/api/option"
	"google.golang.org/api/pubsub/v1"
)

// QuarantineNotifier publishes quarantine state transitions observed on
// retcon.QuarantinedRows in the change stream.
type QuarantineNotifier interface {
	NotifyQuarantine(ctx context.Context, ev QuarantineEvent) error
}

// AlertNotifier delivers newly recorded alerts (e.g., to a webhook).
type AlertNotifier interface {
	NotifyAlert(ctx context.Context, alert Alert) error
}

// PubSubQuarantineNotifier publishes JSON QuarantineEvent payloads to a Google
// Cloud Pub/Sub topic via the Pub/Sub REST API.
type PubSubQuarantineNotifier struct {
	svc       *pubsub.Service
	topicPath string
}

// NewPubSubQuarantineNotifier creates a PubSubQuarantineNotifier for topic
// (either a bare topic ID or a full "projects/<p>/topics/<t>" resource path).
func NewPubSubQuarantineNotifier(ctx context.Context, project, topic string, opts ...option.ClientOption) (*PubSubQuarantineNotifier, error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, fmt.Errorf("pubsub notify topic is required")
	}
	topicPath := topic
	if !strings.HasPrefix(topic, "projects/") {
		project = strings.TrimSpace(project)
		if project == "" {
			return nil, fmt.Errorf("project is required for short pubsub topic %q", topic)
		}
		topicPath = fmt.Sprintf("projects/%s/topics/%s", project, topic)
	}
	svc, err := pubsub.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("create pubsub service: %w", err)
	}
	return &PubSubQuarantineNotifier{
		svc:       svc,
		topicPath: topicPath,
	}, nil
}

// TopicPath returns the resolved full Pub/Sub topic resource name.
func (n *PubSubQuarantineNotifier) TopicPath() string {
	return n.topicPath
}

// NotifyQuarantine publishes ev as a base64-encoded JSON message with routing
// attributes.
func (n *PubSubQuarantineNotifier) NotifyQuarantine(ctx context.Context, ev QuarantineEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal quarantine event: %w", err)
	}
	req := &pubsub.PublishRequest{
		Messages: []*pubsub.PubsubMessage{
			{
				Data: base64.StdEncoding.EncodeToString(payload),
				Attributes: map[string]string{
					"table":       ev.Table,
					"incident_id": ev.IncidentID,
					"state":       ev.State,
				},
			},
		},
	}
	if _, err := n.svc.Projects.Topics.Publish(n.topicPath, req).Context(ctx).Do(); err != nil {
		return fmt.Errorf("publish quarantine event to %s: %w", n.topicPath, err)
	}
	return nil
}

// WebhookAlertNotifier POSTs JSON Alert payloads to an HTTP(S) webhook URL.
type WebhookAlertNotifier struct {
	url    string
	client *http.Client
}

// NewWebhookAlertNotifier creates a WebhookAlertNotifier targeting webhookURL.
func NewWebhookAlertNotifier(webhookURL string, client *http.Client) (*WebhookAlertNotifier, error) {
	u := strings.TrimSpace(webhookURL)
	if u == "" {
		return nil, fmt.Errorf("alert webhook URL is required")
	}
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		return nil, fmt.Errorf("alert webhook URL must start with http:// or https://: %q", u)
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &WebhookAlertNotifier{url: u, client: client}, nil
}

// NotifyAlert POSTs alert as JSON to the configured webhook URL.
func (n *WebhookAlertNotifier) NotifyAlert(ctx context.Context, alert Alert) error {
	body, err := json.Marshal(alert)
	if err != nil {
		return fmt.Errorf("marshal alert %s: %w", alert.AlertID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build alert webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if alert.AlertID != "" {
		req.Header.Set("Idempotency-Key", alert.AlertID)
	}
	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("post alert %s to webhook: %w", alert.AlertID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("alert webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	return nil
}
