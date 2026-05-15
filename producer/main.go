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

// Order is the domain event this service produces.
// Using a struct + JSON keeps the wire format explicit.
type Order struct {
	ID        int       `json:"id"`
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Amount    float64   `json:"amount"`
	Timestamp time.Time `json:"timestamp"`
}

func main() {
	brokerAddr := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "orders")

	// ── Writer (producer) configuration ───────────────────────────────────────
	// kafka.Writer is the struct-based config (preferred over the older
	// kafka.NewWriter + WriterConfig approach).
	w := &kafka.Writer{
		Addr:  kafka.TCP(brokerAddr),
		Topic: topic,

		// Hash balancer: messages with the same Key always go to the same
		// partition. This guarantees ordering per order ID.
		Balancer: &kafka.Hash{},

		// RequireOne: the leader ACKs the write. Good default for most cases.
		// Use RequireAll for stricter durability (slower).
		RequiredAcks: kafka.RequireOne,

		// Async: false (default) — WriteMessages blocks until the broker ACKs.
		// This gives the strongest delivery guarantee from the producer side.
		Async: false,
	}
	defer func() {
		if err := w.Close(); err != nil {
			log.Printf("failed to close writer: %v", err)
		}
	}()

	// signal.NotifyContext is the idiomatic way to handle CTRL+C in Go 1.16+
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("Producer started | broker=%s  topic=%s", brokerAddr, topic)

	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			log.Println("Producer shutting down gracefully…")
			return
		default:
		}

		order := Order{
			ID:        i,
			Product:   fmt.Sprintf("product-%d", i%5+1),
			Quantity:  i%10 + 1,
			Amount:    float64(i) * 9.99,
			Timestamp: time.Now().UTC(),
		}

		payload, err := json.Marshal(order)
		if err != nil {
			log.Printf("json.Marshal error: %v", err)
			continue
		}

		msg := kafka.Message{
			// Key drives partition routing (Hash balancer).
			// Messages with the same key always land on the same partition
			// → guaranteed ordering per order ID.
			Key:   []byte(fmt.Sprintf("order-%d", order.ID)),
			Value: payload,

			// Headers are metadata transported alongside the message
			// (not part of the payload).
			Headers: []kafka.Header{
				{Key: "content-type", Value: []byte("application/json")},
				{Key: "source-service", Value: []byte("order-service")},
				{Key: "schema-version", Value: []byte("1.0")},
			},
		}

		// Give each write attempt a hard deadline so a slow broker does
		// not block the producer forever.
		writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = w.WriteMessages(writeCtx, msg)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				// Parent context cancelled → clean shutdown
				log.Println("Producer shutting down gracefully…")
				return
			}
			log.Printf("write error: %v — retrying in 2s", err)
			time.Sleep(2 * time.Second)
			continue
		}

		log.Printf("[PRODUCED] key=%-12s | id=%4d  product=%-12s  qty=%2d  amount=$%.2f",
			msg.Key, order.ID, order.Product, order.Quantity, order.Amount)

		// Throttle to 1 message per second so the demo is easy to watch.
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
