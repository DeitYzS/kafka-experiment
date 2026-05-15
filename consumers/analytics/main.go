package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sort"
	"sync"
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

// ── In-memory aggregation store ───────────────────────────────────────────────
//
// In production this would be Redis, a time-series DB, or ClickHouse.
// Here we keep it in memory to show the aggregation logic clearly.

type Stats struct {
	mu sync.RWMutex

	TotalOrders   int64
	TotalRevenue  float64
	TotalItems    int64
	ProductCounts map[string]int64   // product → order count
	ProductRev    map[string]float64 // product → total revenue
	HourlyOrders  map[string]int64   // "2006-01-02 15" → order count
}

func newStats() *Stats {
	return &Stats{
		ProductCounts: make(map[string]int64),
		ProductRev:    make(map[string]float64),
		HourlyOrders:  make(map[string]int64),
	}
}

func (s *Stats) record(o Order) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.TotalOrders++
	s.TotalRevenue += o.Amount
	s.TotalItems += int64(o.Quantity)
	s.ProductCounts[o.Product]++
	s.ProductRev[o.Product] += o.Amount

	hourKey := o.Timestamp.UTC().Format("2006-01-02 15h")
	s.HourlyOrders[hourKey]++
}

func (s *Stats) topProducts(n int) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	type kv struct {
		Product string
		Count   int64
	}
	list := make([]kv, 0, len(s.ProductCounts))
	for p, c := range s.ProductCounts {
		list = append(list, kv{p, c})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Count > list[j].Count })

	out := make([]string, 0, n)
	for i := 0; i < n && i < len(list); i++ {
		out = append(out, list[i].Product)
	}
	return out
}

func (s *Stats) snapshot() (int64, float64, int64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var avg float64
	if s.TotalOrders > 0 {
		avg = s.TotalRevenue / float64(s.TotalOrders)
	}
	return s.TotalOrders, s.TotalRevenue, s.TotalItems, avg
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	brokerAddr := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "orders")
	groupID := "analytics-group"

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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stats := newStats()

	log.Printf("[analytics] started | group=%s  reads=%s", groupID, topic)
	log.Println("[analytics] aggregating: revenue · top products · hourly breakdown")

	// ── Periodic report printer ───────────────────────────────────────────────
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				printReport(stats)
			}
		}
	}()

	// ── Consume loop ──────────────────────────────────────────────────────────
	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[analytics] shutting down…")
				printReport(stats) // final report on exit
				return
			}
			log.Printf("[analytics] fetch error: %v", err)
			continue
		}

		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("[analytics] bad message: %v — skipping", err)
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		stats.record(order)

		log.Printf("[analytics] ▶ P%d offset=%-5d | order #%d  %-12s  $%.2f  [total=%d  rev=$%.2f]",
			msg.Partition, msg.Offset,
			order.ID, order.Product, order.Amount,
			stats.TotalOrders, stats.TotalRevenue)

		_ = r.CommitMessages(ctx, msg)
	}
}

func printReport(s *Stats) {
	orders, rev, items, avg := s.snapshot()
	top := s.topProducts(3)

	log.Println("┌─────────────────── Analytics Report ───────────────────────┐")
	log.Printf("│  Total orders   : %d", orders)
	log.Printf("│  Total revenue  : $%.2f", rev)
	log.Printf("│  Total items    : %d", items)
	log.Printf("│  Avg order value: $%.2f", avg)
	log.Printf("│  Top products   : %v", top)
	log.Println("└─────────────────────────────────────────────────────────────┘")
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
