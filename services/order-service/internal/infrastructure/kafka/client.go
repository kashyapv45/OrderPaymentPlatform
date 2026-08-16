// Package kafka provides Kafka producer and consumer implementations
// for the Order Service event streaming.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/org/platform/services/order-service/internal/saga"
	"github.com/org/platform/shared/events"
	"github.com/org/platform/shared/observability"
)

// ── Producer ──────────────────────────────────────────────────

// Producer wraps a Kafka client for producing domain events.
type Producer struct {
	client *kgo.Client
}

// NewProducer creates a new idempotent Kafka Producer.
func NewProducer(brokers []string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(30_000_000_000), // 30s
	)
	if err != nil {
		return nil, fmt.Errorf("kafka.NewProducer: %w", err)
	}
	return &Producer{client: client}, nil
}

// Publish serializes value to JSON and produces it to the given topic.
func (p *Producer) Publish(ctx context.Context, topic, key string, value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("Producer.Publish: marshal: %w", err)
	}

	// Inject trace context into Kafka headers
	traceHeaders := observability.InjectKafkaHeaders(ctx)
	var headers []kgo.RecordHeader
	for k, v := range traceHeaders {
		headers = append(headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}

	record := &kgo.Record{
		Topic:   topic,
		Key:     []byte(key),
		Value:   data,
		Headers: headers,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("Producer.Publish: produce: %w", err)
	}
	return nil
}

// Close flushes and closes the Kafka client.
func (p *Producer) Close() {
	p.client.Close()
}

// ── Consumer ──────────────────────────────────────────────────

// Consumer reads saga callback events from Kafka and routes them
// to the saga orchestrator.
type Consumer struct {
	client       *kgo.Client
	orchestrator *saga.Orchestrator
	log          *zap.Logger
	tracer       trace.Tracer
	stopCh       chan struct{}
}

// NewConsumer creates a new Kafka Consumer for saga callback topics.
func NewConsumer(
	brokers []string,
	group string,
	topics []string,
	orchestrator *saga.Orchestrator,
	log *zap.Logger,
	tracer trace.Tracer,
) *Consumer {
	client, _ := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
	)

	return &Consumer{
		client:       client,
		orchestrator: orchestrator,
		log:          log,
		tracer:       tracer,
		stopCh:       make(chan struct{}),
	}
}

// Start begins consuming messages. Blocks until Stop() is called.
func (c *Consumer) Start(ctx context.Context) error {
	c.log.Info("kafka consumer started")

	for {
		select {
		case <-c.stopCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return nil
		}

		fetches.EachError(func(_ string, _ int32, err error) {
			c.log.Error("kafka fetch error", zap.Error(err))
		})

		fetches.EachRecord(func(record *kgo.Record) {
			if err := c.processRecord(ctx, record); err != nil {
				c.log.Error("failed to process record",
					zap.String("topic", record.Topic),
					zap.Error(err),
				)
				// In production: route to DLQ after retry exhaustion
				return
			}
		})

		if err := c.client.CommitUncommittedOffsets(ctx); err != nil {
			c.log.Error("failed to commit offsets", zap.Error(err))
		}
	}
}

// Stop signals the consumer to stop gracefully.
func (c *Consumer) Stop() {
	close(c.stopCh)
	c.client.Close()
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record) error {
	// Extract trace context from Kafka headers
	headers := make(map[string]string, len(record.Headers))
	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}
	ctx = observability.ExtractKafkaContext(ctx, headers)

	// Determine event type from headers or payload
	var envelope events.EventEnvelope
	if err := json.Unmarshal(record.Value, &envelope); err != nil {
		return fmt.Errorf("processRecord: unmarshal envelope: %w", err)
	}

	payloadBytes, err := json.Marshal(envelope.Payload)
	if err != nil {
		return fmt.Errorf("processRecord: re-marshal payload: %w", err)
	}

	switch envelope.EventType {
	case events.EventTypeInventoryReserved:
		var ev events.InventoryReservedPayload
		if err := json.Unmarshal(payloadBytes, &ev); err != nil {
			return err
		}
		return c.orchestrator.HandleInventoryReserved(ctx, ev)

	case events.EventTypeInventoryFailed:
		var ev events.InventoryFailedPayload
		if err := json.Unmarshal(payloadBytes, &ev); err != nil {
			return err
		}
		return c.orchestrator.HandleInventoryFailed(ctx, ev)

	case events.EventTypePaymentCompleted:
		var ev events.PaymentCompletedPayload
		if err := json.Unmarshal(payloadBytes, &ev); err != nil {
			return err
		}
		return c.orchestrator.HandlePaymentCompleted(ctx, ev)

	case events.EventTypePaymentFailed:
		var ev events.PaymentFailedPayload
		if err := json.Unmarshal(payloadBytes, &ev); err != nil {
			return err
		}
		return c.orchestrator.HandlePaymentFailed(ctx, ev)

	default:
		c.log.Debug("unhandled event type — skipping",
			zap.String("event_type", envelope.EventType),
			zap.String("topic", record.Topic),
		)
	}

	return nil
}
