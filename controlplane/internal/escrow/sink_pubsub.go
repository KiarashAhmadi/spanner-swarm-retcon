package escrow

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"cloud.google.com/go/pubsub/v2"
	"google.golang.org/api/option"
)

// PubSubSinkConfig configures a Cloud Pub/Sub sink (M7.3).
type PubSubSinkConfig struct {
	Project string `json:"project,omitempty"`
	Topic   string `json:"topic"`
}

// PubSubSink publishes action/compensation JSON payloads to a Cloud Pub/Sub
// topic with action_id and idempotency_key message attributes.
type PubSubSink struct {
	publisher  *pubsub.Publisher
	ownsClient *pubsub.Client
	stopOnce   sync.Once
}

// NewPubSubSink creates a standalone PubSubSink for cfg. If client is non-nil,
// the caller retains ownership of client; otherwise a new pubsub.Client is
// created using opts and closed when Close() is called.
func NewPubSubSink(ctx context.Context, cfg PubSubSinkConfig, defaultProject string, client *pubsub.Client, opts ...option.ClientOption) (*PubSubSink, error) {
	project, topicName, err := resolvePubSubTarget(cfg, defaultProject)
	if err != nil {
		return nil, err
	}
	var owned *pubsub.Client
	if client == nil {
		c, err := pubsub.NewClient(ctx, project, opts...)
		if err != nil {
			return nil, fmt.Errorf("create pubsub client for project %q: %w", project, err)
		}
		client = c
		owned = c
	}
	return &PubSubSink{
		publisher:  client.Publisher(topicName),
		ownsClient: owned,
	}, nil
}

// Send publishes req as JSON data with action_id, idempotency_key, action_type,
// and step_id attributes, blocking until Pub/Sub acknowledges the publish.
func (s *PubSubSink) Send(ctx context.Context, req DispatchRequest) error {
	body, err := req.marshalBody()
	if err != nil {
		return fmt.Errorf("marshal pubsub dispatch request: %w", err)
	}
	attrs := map[string]string{
		"action_id":       req.ActionID,
		"idempotency_key": req.EffectiveIdempotencyKey(),
		"action_type":     req.ActionType,
		"step_id":         req.StepID,
	}
	if req.IsCompensation {
		attrs["compensation"] = "true"
		if req.IncidentID != "" {
			attrs["incident_id"] = req.IncidentID
		}
	}
	res := s.publisher.Publish(ctx, &pubsub.Message{
		Data:       body,
		Attributes: attrs,
	})
	if _, err := res.Get(ctx); err != nil {
		return fmt.Errorf("pubsub publish action %s: %w", req.ActionID, err)
	}
	return nil
}

// Close flushes and stops the underlying Pub/Sub publisher (and closes the
// Pub/Sub client if owned by this sink).
func (s *PubSubSink) Close() error {
	var err error
	s.stopOnce.Do(func() {
		if s.publisher != nil {
			s.publisher.Stop()
		}
		if s.ownsClient != nil {
			err = s.ownsClient.Close()
		}
	})
	return err
}

// resolvePubSubTarget resolves project and full topic name
// (projects/<project>/topics/<topic>) from cfg and defaultProject.
func resolvePubSubTarget(cfg PubSubSinkConfig, defaultProject string) (project, topicName string, err error) {
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return "", "", fmt.Errorf("pubsub sink requires a non-empty topic")
	}
	if strings.HasPrefix(topic, "projects/") {
		parts := strings.Split(topic, "/")
		if len(parts) != 4 || parts[0] != "projects" || parts[2] != "topics" || parts[1] == "" || parts[3] == "" {
			return "", "", fmt.Errorf("invalid pubsub topic resource %q", cfg.Topic)
		}
		return parts[1], topic, nil
	}
	if strings.Contains(topic, "/") {
		return "", "", fmt.Errorf("invalid pubsub topic %q", cfg.Topic)
	}
	project = strings.TrimSpace(cfg.Project)
	if project == "" {
		project = strings.TrimSpace(defaultProject)
	}
	if project == "" {
		return "", "", fmt.Errorf("pubsub sink topic %q requires a project", topic)
	}
	return project, fmt.Sprintf("projects/%s/topics/%s", project, topic), nil
}
