package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"regexp"
	"strconv"
	"time"

	"loadwatch/internal/stream"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

var (
	sourceName = regexp.MustCompile("^[a-z0-9-]{1,32}$")
	accepted   = promauto.NewCounter(prometheus.CounterOpts{Name: "loadwatch_samples_total", Help: "Accepted samples."})
	anomalies  = promauto.NewCounter(prometheus.CounterOpts{Name: "loadwatch_anomalies_total", Help: "Samples with one or more outliers."})
	high       = promauto.NewCounter(prometheus.CounterOpts{Name: "loadwatch_high_forecasts_total", Help: "Forecasts above the RPS limit."})
	latency    = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "loadwatch_ingest_seconds", Help: "POST handler duration.",
		Buckets: []float64{.00025, .0005, .001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 2},
	})
)

type job struct {
	ctx    context.Context
	source string
	point  stream.Sample
	done   chan result
}

type result struct {
	report stream.Report
	err    error
}

func worker(store stream.Store, queue <-chan job) {
	for j := range queue {
		if j.ctx.Err() != nil {
			continue
		}
		r, err := store.Append(j.ctx, j.source, j.point)
		if err == nil {
			accepted.Inc()
			if r.HighLoad {
				high.Inc()
			}
			if r.Anomaly {
				anomalies.Inc()
				log.Printf("source=%s timestamp=%d cpu_outlier=%t rps_outlier=%t cpu=%.2f rps=%.2f", j.source, r.Timestamp, r.CPU.Outlier, r.RPS.Outlier, r.CPU.Value, r.RPS.Value)
			}
		}
		j.done <- result{r, err}
	}
}

func respond(w http.ResponseWriter, r stream.Report, err error) {
	switch {
	case errors.Is(err, redis.Nil):
		http.Error(w, "Нет данных для источника", 404)
	case err != nil:
		http.Error(w, "Не удалось получить окно измерений", 503)
	default:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(r)
	}
}

func routes(store stream.Store) http.Handler {
	q := make(chan job, 256)
	for range 8 {
		go worker(store, q)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /metrics", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() { latency.Observe(time.Since(start).Seconds()) }()
		var p stream.Sample
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		d.DisallowUnknownFields()
		if d.Decode(&p) != nil || d.Decode(new(any)) != io.EOF || !p.Valid() {
			http.Error(w, "Проверьте timestamp, cpu и rps", 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		j := job{ctx, r.URL.Query().Get("source"), p, make(chan result, 1)}
		select {
		case q <- j:
		default:
			http.Error(w, "Очередь заполнена", 503)
			return
		}
		select {
		case out := <-j.done:
			respond(w, out.report, out.err)
		case <-ctx.Done():
			http.Error(w, "Истекло время ожидания", 504)
		}
	})
	mux.HandleFunc("GET /analyze", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		report, status, err := store.Read(ctx, r.URL.Query().Get("source"), r.Header.Get("Cache-Control") == "no-cache")
		if err == nil {
			w.Header().Set("X-Cache", status)
		}
		respond(w, report, err)
	})
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if store.DB.Ping(r.Context()).Err() != nil {
			http.Error(w, "Redis недоступен", 503)
			return
		}
		w.WriteHeader(204)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/analyze" || r.Method == "POST" {
			if !sourceName.MatchString(r.URL.Query().Get("source")) {
				http.Error(w, "Укажите source из 1-32 символов a-z, 0-9 или дефиса", 400)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	limit := 800.0
	if v := os.Getenv("RPS_LIMIT"); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n == 0 {
			log.Fatal("RPS_LIMIT должен быть целым положительным числом")
		}
		limit = float64(n)
	}
	db := redis.NewClient(&redis.Options{
		Addr: addr, MaxRetries: -1, ContextTimeoutEnabled: true,
		DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
	})
	go func() { log.Print(http.ListenAndServe("127.0.0.1:6060", nil)) }()
	srv := http.Server{
		Addr: ":8080", Handler: routes(stream.Store{DB: db, Threshold: limit}),
		ReadTimeout: 3 * time.Second, WriteTimeout: 6 * time.Second, IdleTimeout: 30 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
