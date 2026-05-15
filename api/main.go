package main

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

//go:embed frontend
var frontendFiles embed.FS

const maxHistory = 200

// ── Types ─────────────────────────────────────────────────────────────────────

type KafkaEvent struct {
	Partition int               `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       string            `json:"key"`
	Topic     string            `json:"topic"`
	Timestamp time.Time         `json:"timestamp"`
	Headers   map[string]string `json:"headers"`
	Value     json.RawMessage   `json:"value"`
}

type ProductStat struct {
	Name    string  `json:"name"`
	Count   int64   `json:"count"`
	Revenue float64 `json:"revenue"`
}

type Stats struct {
	Total        int64              `json:"total"`
	Rate         float64            `json:"rate"`
	Partitions   map[int]int64      `json:"partitions"`
	TopicCounts  map[string]int64   `json:"topicCounts"`
	TotalRevenue float64            `json:"totalRevenue"`
	AvgOrder     float64            `json:"avgOrder"`
	TopProducts  []ProductStat      `json:"topProducts"`
}

type Envelope struct {
	Type string      `json:"type"`
	Data interface{} `json:"data"`
}

// ── Hub ───────────────────────────────────────────────────────────────────────

type Hub struct {
	mu           sync.RWMutex
	clients      map[chan Envelope]struct{}
	history      []KafkaEvent
	stats        Stats
	recentTs     []time.Time
	productCount map[string]int64
	productRev   map[string]float64
	orderCount   int64
}

func newHub() *Hub {
	return &Hub{
		clients: make(map[chan Envelope]struct{}),
		history: make([]KafkaEvent, 0, maxHistory),
		stats: Stats{
			Partitions:  make(map[int]int64),
			TopicCounts: make(map[string]int64),
			TopProducts: []ProductStat{},
		},
		productCount: make(map[string]int64),
		productRev:   make(map[string]float64),
	}
}

func (h *Hub) subscribe() chan Envelope {
	ch := make(chan Envelope, 64)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *Hub) unsubscribe(ch chan Envelope) {
	h.mu.Lock()
	if _, ok := h.clients[ch]; ok {
		delete(h.clients, ch)
		close(ch)
	}
	h.mu.Unlock()
}

func (h *Hub) publish(event KafkaEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Global counter + partition offset
	h.stats.Total++
	h.stats.Partitions[event.Partition] = event.Offset

	// Per-topic counter
	h.stats.TopicCounts[event.Topic]++

	// Analytics: extract order data from the "orders" topic
	if event.Topic == "orders" {
		var o struct {
			Product  string     `json:"product"`
			Quantity int        `json:"quantity"`
			Amount   json.Number `json:"amount"`
		}
		if err := json.Unmarshal(event.Value, &o); err == nil && o.Product != "" {
			amount, _ := o.Amount.Float64()
			h.orderCount++
			h.productCount[o.Product]++
			h.productRev[o.Product] += amount
			h.stats.TotalRevenue = math.Round((h.stats.TotalRevenue+amount)*100) / 100
			h.stats.AvgOrder = math.Round((h.stats.TotalRevenue/float64(h.orderCount))*100) / 100
			h.stats.TopProducts = h.topProducts(5)
		}
	}

	// Rolling 5-second rate (counts all topics)
	now := time.Now()
	h.recentTs = append(h.recentTs, now)
	cutoff := now.Add(-5 * time.Second)
	i := 0
	for i < len(h.recentTs) && h.recentTs[i].Before(cutoff) {
		i++
	}
	h.recentTs = h.recentTs[i:]
	h.stats.Rate = float64(len(h.recentTs)) / 5.0

	// Ring buffer
	if len(h.history) >= maxHistory {
		h.history = h.history[1:]
	}
	h.history = append(h.history, event)

	// Broadcast
	msgEnv := Envelope{Type: "message", Data: event}
	statsCopy := h.copyStats()
	statsEnv := Envelope{Type: "stats", Data: statsCopy}

	for ch := range h.clients {
		select {
		case ch <- msgEnv:
		default:
		}
		select {
		case ch <- statsEnv:
		default:
		}
	}
}

// topProducts returns the top N products by order count (must hold h.mu.Lock).
func (h *Hub) topProducts(n int) []ProductStat {
	type kv struct {
		name  string
		count int64
	}
	list := make([]kv, 0, len(h.productCount))
	for name, count := range h.productCount {
		list = append(list, kv{name, count})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].count > list[j].count })

	out := make([]ProductStat, 0, n)
	for i := 0; i < n && i < len(list); i++ {
		out = append(out, ProductStat{
			Name:    list[i].name,
			Count:   list[i].count,
			Revenue: math.Round(h.productRev[list[i].name]*100) / 100,
		})
	}
	return out
}

func (h *Hub) snapshot() ([]KafkaEvent, Stats) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	hist := make([]KafkaEvent, len(h.history))
	copy(hist, h.history)
	return hist, h.copyStats()
}

// copyStats makes a deep copy of current stats (caller must hold at least RLock).
func (h *Hub) copyStats() Stats {
	prods := make([]ProductStat, len(h.stats.TopProducts))
	copy(prods, h.stats.TopProducts)
	return Stats{
		Total:        h.stats.Total,
		Rate:         h.stats.Rate,
		Partitions:   copyMap(h.stats.Partitions),
		TopicCounts:  copyMapStr(h.stats.TopicCounts),
		TotalRevenue: h.stats.TotalRevenue,
		AvgOrder:     h.stats.AvgOrder,
		TopProducts:  prods,
	}
}

func copyMap(src map[int]int64) map[int]int64 {
	dst := make(map[int]int64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func copyMapStr(src map[string]int64) map[string]int64 {
	dst := make(map[string]int64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// ── Kafka Consumers ───────────────────────────────────────────────────────────

// consumeTopics fans out into one goroutine per topic.
// The API subscribes to all 4 topics so the dashboard sees the full picture.
func consumeTopics(ctx context.Context, hub *Hub) {
	broker := getEnv("KAFKA_BROKER", "localhost:9092")

	topics := []struct{ name, group string }{
		{"orders",        "api-orders-reader"},
		{"orders.events", "api-events-reader"},
		{"notifications", "api-notif-reader"},
		{"orders.dlq",    "api-dlq-reader"},
	}
	for _, t := range topics {
		go consumeTopic(ctx, hub, broker, t.name, t.group)
	}
}

func consumeTopic(ctx context.Context, hub *Hub, broker, topic, groupID string) {
	for ctx.Err() == nil {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        []string{broker},
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10 << 20,
			CommitInterval: time.Second,
			StartOffset:    kafka.FirstOffset,
		})
		log.Printf("[api-consumer] connected  topic=%-20s  group=%s", topic, groupID)

		for {
			msg, err := r.FetchMessage(ctx)
			if err != nil {
				r.Close()
				if ctx.Err() != nil {
					return
				}
				log.Printf("[api-consumer] fetch error topic=%s: %v — retry in 3s", topic, err)
				select {
				case <-time.After(3 * time.Second):
				case <-ctx.Done():
					return
				}
				break
			}

			headers := make(map[string]string, len(msg.Headers))
			for _, h := range msg.Headers {
				headers[h.Key] = string(h.Value)
			}

			var value json.RawMessage
			if json.Valid(msg.Value) {
				value = msg.Value
			} else {
				value, _ = json.Marshal(string(msg.Value))
			}

			hub.publish(KafkaEvent{
				Partition: msg.Partition,
				Offset:    msg.Offset,
				Key:       string(msg.Key),
				Topic:     msg.Topic,
				Timestamp: msg.Time,
				Headers:   headers,
				Value:     value,
			})
			_ = r.CommitMessages(ctx, msg)
		}
	}
}

// ── HTTP Handlers ─────────────────────────────────────────────────────────────

func sseHandler(hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "SSE not supported", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Access-Control-Allow-Origin", "*")

		ch := hub.subscribe()
		defer hub.unsubscribe(ch)

		// Replay history + current stats for the newly connected client
		hist, stats := hub.snapshot()
		writeEnv := func(env Envelope) {
			b, _ := json.Marshal(env)
			fmt.Fprintf(w, "data: %s\n\n", b)
		}
		for _, e := range hist {
			writeEnv(Envelope{Type: "message", Data: e})
		}
		writeEnv(Envelope{Type: "stats", Data: stats})
		flusher.Flush()

		// Heartbeat keeps the connection alive through proxies
		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case env, ok := <-ch:
				if !ok {
					return
				}
				b, _ := json.Marshal(env)
				fmt.Fprintf(w, "data: %s\n\n", b)
				flusher.Flush()
			case <-ticker.C:
				fmt.Fprintf(w, ": ping\n\n")
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	}
}

func statsHandler(hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, stats := hub.snapshot()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(stats)
	}
}

// produceHandler lets the dashboard UI send a test order directly into Kafka.
func produceHandler(writer *kafka.Writer) http.HandlerFunc {
	var counter atomic.Int64
	products := []string{
		"laptop", "headphones", "keyboard", "mouse",
		"monitor", "webcam", "microphone", "desk-lamp",
	}

	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		id := counter.Add(1)
		product := products[rand.Intn(len(products))]
		qty := rand.Intn(10) + 1
		// Unit price: $1.00 – $99.99
		unitPrice := float64(rand.Intn(9900)+100) / 100.0
		amount := float64(qty) * unitPrice

		payload, _ := json.Marshal(map[string]interface{}{
			"id":        id,
			"product":   product,
			"quantity":  qty,
			"amount":    math.Round(amount*100) / 100,
			"timestamp": time.Now().UTC(),
		})

		key := fmt.Sprintf("order-%d", id)
		msg := kafka.Message{
			Key:   []byte(key),
			Value: payload,
			Headers: []kafka.Header{
				{Key: "content-type", Value: []byte("application/json")},
				{Key: "source-service", Value: []byte("dashboard")},
			},
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		if err := writer.WriteMessages(ctx, msg); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "key": key})
	}
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	brokerAddr := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "orders")
	addr := getEnv("API_ADDR", ":3001")

	hub := newHub()

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokerAddr),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go consumeTopics(ctx, hub)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/stream", sseHandler(hub))
	mux.HandleFunc("/api/stats", statsHandler(hub))
	mux.HandleFunc("/api/produce", produceHandler(writer))

	sub, err := fs.Sub(frontendFiles, "frontend")
	if err != nil {
		log.Fatalf("embed sub: %v", err)
	}
	fileServer := http.FileServer(http.FS(sub))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Try to serve the file directly; fall back to index.html for SPA routes
		path := r.URL.Path
		if path != "/" {
			if _, err := fs.Stat(sub, path[1:]); err != nil {
				r.URL.Path = "/"
			}
		}
		fileServer.ServeHTTP(w, r)
	})

	srv := &http.Server{
		Addr:        addr,
		Handler:     mux,
		ReadTimeout: 5 * time.Second,
		// WriteTimeout intentionally omitted — SSE streams must not time out
		IdleTimeout: 60 * time.Second,
	}

	go func() {
		<-ctx.Done()
		log.Println("Shutting down API server…")
		sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sCtx)
		_ = writer.Close()
	}()

	log.Printf("Kafka Dashboard → http://localhost%s", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server: %v", err)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
