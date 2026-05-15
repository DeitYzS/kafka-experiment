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

// ── Domain types ──────────────────────────────────────────────────────────────

type Order struct {
	ID        int       `json:"id"`
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Amount    float64   `json:"amount"`
	Timestamp time.Time `json:"timestamp"`
}

// Notification is the event published to the "notifications" topic.
// Downstream services (email, SMS, push) subscribe to that topic independently.
type Notification struct {
	OrderID   int       `json:"order_id"`
	Channel   string    `json:"channel"`  // "email" | "sms" | "push"
	Recipient string    `json:"recipient"` // simulated — real system would look up the user
	Subject   string    `json:"subject"`
	Body      string    `json:"body"`
	SentAt    time.Time `json:"sent_at"`
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	brokerAddr := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "orders")
	groupID := "notification-group"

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

	// Writer — publishes to "notifications"
	// Downstream delivery workers (email/sms/push) each subscribe with their
	// own consumer group, consuming every notification independently.
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokerAddr),
		Topic:        "notifications",
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
	}
	defer w.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("[notification] started | group=%s  reads=%s  writes=notifications", groupID, topic)

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[notification] shutting down…")
				return
			}
			log.Printf("[notification] fetch error: %v", err)
			continue
		}

		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("[notification] bad message: %v — skipping", err)
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		log.Printf("[notification] ▶ P%d offset=%-5d | order #%d  %s × %d",
			msg.Partition, msg.Offset, order.ID, order.Product, order.Quantity)

		// ── Build notification payloads for each channel ──────────────────────
		channels := []struct {
			channel   string
			recipient string
		}{
			{"email", fmt.Sprintf("customer-%d@example.com", order.ID)},
			{"sms", fmt.Sprintf("+66-8%07d", order.ID%9999999)},
			{"push", fmt.Sprintf("device-token-%d", order.ID)},
		}

		var msgs []kafka.Message
		for _, ch := range channels {
			n := Notification{
				OrderID:   order.ID,
				Channel:   ch.channel,
				Recipient: ch.recipient,
				Subject:   fmt.Sprintf("Order #%d Received – %s", order.ID, order.Product),
				Body: fmt.Sprintf(
					"Hi! Your order for %d × %s ($%.2f) has been received and is being processed.",
					order.Quantity, order.Product, order.Amount,
				),
				SentAt: time.Now().UTC(),
			}
			payload, _ := json.Marshal(n)
			msgs = append(msgs, kafka.Message{
				// Key = channel so all notifications for the same channel
				// always land on the same partition → ordered delivery per channel
				Key:   []byte(ch.channel),
				Value: payload,
				Headers: []kafka.Header{
					{Key: "channel", Value: []byte(ch.channel)},
					{Key: "order-id", Value: []byte(fmt.Sprintf("%d", order.ID))},
				},
			})
		}

		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := w.WriteMessages(pubCtx, msgs...); err != nil {
			log.Printf("[notification] publish error: %v — will retry", err)
			cancel()
			continue // no commit → redelivery
		}
		cancel()

		log.Printf("[notification] ✓ order #%d → notifications [email + sms + push]", order.ID)
		_ = r.CommitMessages(ctx, msg)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
