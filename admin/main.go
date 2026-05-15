package main

import (
	"log"
	"net"
	"strconv"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokerAddr := "localhost:9092"

	// ── Connect to any broker to discover the controller ──────────────────────
	// Kafka requires topic-management commands to be sent to the controller
	// broker, not just any broker. We first dial any node, ask it who the
	// controller is, then dial the controller directly.
	conn, err := kafka.Dial("tcp", brokerAddr)
	if err != nil {
		log.Fatalf("failed to connect to broker %s: %v", brokerAddr, err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		log.Fatalf("failed to discover controller: %v", err)
	}
	log.Printf("Controller broker → %s:%d", controller.Host, controller.Port)

	ctrlConn, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		log.Fatalf("failed to connect to controller: %v", err)
	}
	defer ctrlConn.Close()

	// ── Define topics ─────────────────────────────────────────────────────────
	//
	// NumPartitions:     controls parallelism.
	//   Rule of thumb → partitions = expected_peak_consumers × 2
	//   (Extra headroom lets you scale consumers without repartitioning.)
	//
	// ReplicationFactor: 1 is fine for local dev.
	//   Use ≥ 2 (ideally 3) in production for fault tolerance.
	topics := []kafka.TopicConfig{
		{
			Topic:             "orders",
			NumPartitions:     3,
			ReplicationFactor: 1,
		},
		{
			// Published by consumers/processor after successful order processing.
			// Consumed by downstream services (fulfillment, loyalty points, etc.)
			Topic:             "orders.events",
			NumPartitions:     3,
			ReplicationFactor: 1,
		},
		{
			// Published by consumers/notification (email + sms + push payloads).
			Topic:             "notifications",
			NumPartitions:     3,
			ReplicationFactor: 1,
		},
		{
			// Dead-Letter Queue: unprocessable messages land here.
			Topic:             "orders.dlq",
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
	}

	// CreateTopics is idempotent — safe to call even if topics already exist.
	if err := ctrlConn.CreateTopics(topics...); err != nil {
		log.Printf("CreateTopics (may already exist): %v", err)
	} else {
		log.Println("Topics created successfully")
	}

	// ── List all partitions (topic overview) ──────────────────────────────────
	partitions, err := conn.ReadPartitions()
	if err != nil {
		log.Fatalf("failed to read partitions: %v", err)
	}

	topicMap := make(map[string]int)
	for _, p := range partitions {
		topicMap[p.Topic]++
	}

	log.Println("\nAvailable topics:")
	for t, count := range topicMap {
		log.Printf("  %-35s  partitions: %d", t, count)
	}
}
