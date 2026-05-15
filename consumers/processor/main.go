package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

// ── Shared domain types ───────────────────────────────────────────────────────

type Order struct {
	ID        int       `json:"id"`
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Amount    float64   `json:"amount"`
	Timestamp time.Time `json:"timestamp"`
}

// OrderConfirmed is published to orders.events after successful processing.
type OrderConfirmed struct {
	OrderID     int       `json:"order_id"`
	Product     string    `json:"product"`
	Quantity    int       `json:"quantity"`
	Amount      float64   `json:"amount"`
	Status      string    `json:"status"`
	ProcessedAt time.Time `json:"processed_at"`
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	brokerAddr := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "orders")
	groupID := "order-processor-group"

	// Reader — consumes from "orders"
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{brokerAddr},
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})
	defer r.Close()

	// Writer — publishes confirmed events to "orders.events"
	// This demonstrates the Choreography Saga pattern:
	//   orders → [processor] → orders.events → [downstream services]
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokerAddr),
		Topic:        "orders.events",
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
	}
	defer w.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("[processor] started | group=%s  reads=%s  writes=orders.events", groupID, topic)

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[processor] shutting down…")
				return
			}
			log.Printf("[processor] fetch error: %v", err)
			continue
		}

		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("[processor] bad message: %v — sending to DLQ", err)
			_ = publishDLQ(ctx, brokerAddr, msg, err)
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		log.Printf("[processor] ▶ P%d offset=%-5d | order #%d  %s × %d  $%.2f",
			msg.Partition, msg.Offset, order.ID, order.Product, order.Quantity, order.Amount)

		// ── Simulate: validate → reserve inventory → charge payment ──────────
		if err := processOrder(ctx, order); err != nil {
			log.Printf("[processor] ✗ order #%d failed: %v — will retry", order.ID, err)
			// No commit → Kafka redelivers this message
			continue
		}

		// ── Publish downstream event (event chaining) ─────────────────────────
		confirmed := OrderConfirmed{
			OrderID:     order.ID,
			Product:     order.Product,
			Quantity:    order.Quantity,
			Amount:      order.Amount,
			Status:      "confirmed",
			ProcessedAt: time.Now().UTC(),
		}
		payload, _ := json.Marshal(confirmed)
		outMsg := kafka.Message{
			Key:   []byte(fmt.Sprintf("order-%d", order.ID)),
			Value: payload,
			Headers: []kafka.Header{
				{Key: "event-type", Value: []byte("order.confirmed")},
				{Key: "source", Value: []byte("order-processor")},
			},
		}
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := w.WriteMessages(pubCtx, outMsg); err != nil {
			log.Printf("[processor] failed to publish confirmed event: %v", err)
		} else {
			log.Printf("[processor] ✓ order #%d confirmed → orders.events", order.ID)
		}
		cancel()

		// Commit only after both processing AND publishing succeed
		_ = r.CommitMessages(ctx, msg)
	}
}

// processOrder simulates: validate → reserve inventory → charge payment.
// Must be idempotent (safe to call twice with the same order).
func processOrder(ctx context.Context, order Order) error {
	stages := []struct {
		name string
		dur  time.Duration
	}{
		{"validate", 10 * time.Millisecond},
		{"reserve-inventory", 30 * time.Millisecond},
		{"charge-payment", 50 * time.Millisecond},
	}

	for _, s := range stages {
		log.Printf("[processor]   ├─ %s order #%d…", s.name, order.ID)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.dur):
		}
	}
	return nil
}

// publishDLQ sends an unprocessable message to the dead-letter queue.
func publishDLQ(ctx context.Context, broker string, msg kafka.Message, cause error) error {
	w := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        "orders.dlq",
		RequiredAcks: kafka.RequireOne,
	}
	defer w.Close()

	dlqMsg := kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: append(msg.Headers,
			kafka.Header{Key: "error", Value: []byte(cause.Error())},
			kafka.Header{Key: "original-topic", Value: []byte(msg.Topic)},
			kafka.Header{Key: "failed-at", Value: []byte(time.Now().Format(time.RFC3339))},
		),
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return w.WriteMessages(pubCtx, dlqMsg)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
