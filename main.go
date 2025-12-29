package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Метрика от устройства
type Metric struct {
	Timestamp int64   `json:"timestamp"`
	DeviceID  string  `json:"device_id"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

// Результат анализа
type AnalysisResult struct {
	DeviceID       string  `json:"device_id"`
	CurrentValue   float64 `json:"current_value"`
	RollingAverage float64 `json:"rolling_average"`
	ZScore         float64 `json:"z_score"`
	IsAnomaly      bool    `json:"is_anomaly"`
	Timestamp      int64   `json:"timestamp"`
}

// Хранилище метрик для анализа
type MetricsStore struct {
	mu      sync.RWMutex
	metrics map[string][]float64 // deviceID -> slice of values
	window  int
}

func NewMetricsStore(window int) *MetricsStore {
	return &MetricsStore{
		metrics: make(map[string][]float64),
		window:  window,
	}
}

func (ms *MetricsStore) Add(deviceID string, value float64) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if _, exists := ms.metrics[deviceID]; !exists {
		ms.metrics[deviceID] = make([]float64, 0, ms.window)
	}

	ms.metrics[deviceID] = append(ms.metrics[deviceID], value)

	// Ограничиваем размер окна
	if len(ms.metrics[deviceID]) > ms.window {
		ms.metrics[deviceID] = ms.metrics[deviceID][1:]
	}
}

func (ms *MetricsStore) GetValues(deviceID string) []float64 {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	values, exists := ms.metrics[deviceID]
	if !exists {
		return []float64{}
	}

	// Возвращаем копию
	result := make([]float64, len(values))
	copy(result, values)
	return result
}

// Вычисление rolling average
func calculateRollingAverage(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}

	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

// Вычисление стандартного отклонения
func calculateStdDev(values []float64, mean float64) float64 {
	if len(values) == 0 {
		return 0
	}

	variance := 0.0
	for _, v := range values {
		variance += math.Pow(v-mean, 2)
	}
	variance /= float64(len(values))
	return math.Sqrt(variance)
}

// Вычисление z-score
func calculateZScore(value, mean, stdDev float64) float64 {
	if stdDev == 0 {
		return 0
	}
	return (value - mean) / stdDev
}

// Сервис
type Service struct {
	redis        *redis.Client
	cpuStore     *MetricsStore
	rpsStore     *MetricsStore
	analysisChan chan Metric
	ctx          context.Context
}

// Prometheus метрики
var (
	metricsReceived = promauto.NewCounter(prometheus.CounterOpts{
		Name: "metrics_received_total",
		Help: "Total number of metrics received",
	})

	anomaliesDetected = promauto.NewCounter(prometheus.CounterOpts{
		Name: "anomalies_detected_total",
		Help: "Total number of anomalies detected",
	})

	requestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request duration in seconds",
		Buckets: prometheus.DefBuckets,
	})

	currentRPS = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "current_rps",
		Help: "Current RPS value",
	})
)

func NewService(ctx context.Context, redisAddr string) *Service {
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: "",
		DB:       0,
	})

	// Проверка подключения к Redis
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Printf("Warning: Redis connection failed: %v. Running without cache.", err)
	} else {
		log.Println("Successfully connected to Redis")
	}

	svc := &Service{
		redis:        rdb,
		cpuStore:     NewMetricsStore(50),
		rpsStore:     NewMetricsStore(50),
		analysisChan: make(chan Metric, 1000),
		ctx:          ctx,
	}

	// Запускаем worker для обработки метрик
	go svc.analysisWorker()

	return svc
}

// Worker для асинхронной обработки метрик
func (s *Service) analysisWorker() {
	for metric := range s.analysisChan {
		// Добавляем метрики в хранилище
		s.cpuStore.Add(metric.DeviceID, metric.CPU)
		s.rpsStore.Add(metric.DeviceID, metric.RPS)

		// Кэшируем в Redis
		cacheKey := fmt.Sprintf("metric:%s:%d", metric.DeviceID, metric.Timestamp)
		data, _ := json.Marshal(metric)
		s.redis.Set(s.ctx, cacheKey, data, 5*time.Minute)

		// Обновляем Prometheus метрику
		currentRPS.Set(metric.RPS)
	}
}

// HTTP Handler для приема метрик
func (s *Service) handleMetrics(w http.ResponseWriter, r *http.Request) {
	timer := prometheus.NewTimer(requestDuration)
	defer timer.ObserveDuration()

	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var metric Metric
	if err := json.NewDecoder(r.Body).Decode(&metric); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// Валидация
	if metric.DeviceID == "" || metric.Timestamp == 0 {
		http.Error(w, "Invalid metric data", http.StatusBadRequest)
		return
	}

	// Отправляем в канал для обработки
	select {
	case s.analysisChan <- metric:
		metricsReceived.Inc()
	default:
		log.Println("Analysis channel is full, dropping metric")
	}

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"status": "accepted"})
}

// HTTP Handler для анализа метрик
func (s *Service) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	timer := prometheus.NewTimer(requestDuration)
	defer timer.ObserveDuration()

	deviceID := r.URL.Query().Get("device_id")
	metricType := r.URL.Query().Get("type") // "cpu" or "rps"

	if deviceID == "" || metricType == "" {
		http.Error(w, "Missing device_id or type parameter", http.StatusBadRequest)
		return
	}

	var values []float64
	var currentValue float64

	switch metricType {
	case "cpu":
		values = s.cpuStore.GetValues(deviceID)
		if len(values) > 0 {
			currentValue = values[len(values)-1]
		}
	case "rps":
		values = s.rpsStore.GetValues(deviceID)
		if len(values) > 0 {
			currentValue = values[len(values)-1]
		}
	default:
		http.Error(w, "Invalid type parameter", http.StatusBadRequest)
		return
	}

	if len(values) < 10 {
		http.Error(w, "Not enough data for analysis", http.StatusBadRequest)
		return
	}

	// Вычисляем метрики
	rollingAvg := calculateRollingAverage(values)
	stdDev := calculateStdDev(values, rollingAvg)
	zScore := calculateZScore(currentValue, rollingAvg, stdDev)

	// Определяем аномалию (threshold = 2)
	isAnomaly := math.Abs(zScore) > 2.0
	if isAnomaly {
		anomaliesDetected.Inc()
	}

	result := AnalysisResult{
		DeviceID:       deviceID,
		CurrentValue:   currentValue,
		RollingAverage: rollingAvg,
		ZScore:         zScore,
		IsAnomaly:      isAnomaly,
		Timestamp:      time.Now().Unix(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

// Health check
func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
}

func main() {
	ctx := context.Background()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	service := NewService(ctx, redisAddr)

	// Регистрация handlers
	http.HandleFunc("/metrics", service.handleMetrics)
	http.HandleFunc("/analyze", service.handleAnalyze)
	http.HandleFunc("/health", service.handleHealth)
	http.Handle("/prometheus", promhttp.Handler())

	log.Printf("Starting server on port %s...", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
