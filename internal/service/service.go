package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
	"wb/internal/models"

	"github.com/segmentio/kafka-go"
)

type Service struct {
	LoggerImpl  LoggerInterface
	StorageImpl StorageInterface
	CacheImpl   CacheInterface
}
type LoggerInterface interface {
	Infof(format string, args ...interface{})
}
type StorageInterface interface {
	GetOrderByID(ctx context.Context, orderID string) (models.Order, error)
	GetOrderAll(ctx context.Context) ([]models.Order, error)
	DeleteOrder(ctx context.Context, orderID string) error
	PutOrder(ctx context.Context, order models.Order) error
}
type CacheInterface interface {
	GetOrderByID(ctx context.Context, orderID string) (models.Order, error)
	GetOrderAll(ctx context.Context) ([]models.Order, error)
	Append(ctx context.Context, order models.Order) error
}

func NewService(logger LoggerInterface, storage StorageInterface, cache CacheInterface) *Service {
	return &Service{
		LoggerImpl:  logger,
		StorageImpl: storage,
		CacheImpl:   cache,
	}
}

func (s *Service) ListenAndServe(handler http.Handler) error {
	httpServer := &http.Server{
		Addr:         ":8080",
		Handler:      handler,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	return httpServer.ListenAndServe()
}
func (s *Service) Shutdown(ctx context.Context) error {
	httpServer := &http.Server{
		Addr: ":8080",
	}

	if err := httpServer.Shutdown(ctx); err != nil {
		return err
	}
	return nil
}
func (s *Service) StartCache(ctx context.Context) error {

	orders, err := s.StorageImpl.GetOrderAll(ctx)
	if err != nil {
		return err
	}

	for _, order := range orders {
		if err := s.CacheImpl.Append(ctx, order); err != nil {
			return fmt.Errorf("failed to append order %s to cache: %w", order.OrderUID, err)
		}
	}
	return nil
}

// func (s *Service) ReadingMessages(ctx context.Context) error {
// 	reader := kafka.NewReader(kafka.ReaderConfig{
// 		Brokers:   []string{"localhost:9092"},
// 		Topic:     "test-topic",
// 		Partition: 0,
// 	})

// 	defer reader.Close()
// 	s.LoggerImpl.Infof("Starting Kafka consumer...")

// 	for {
// 		msg, err := reader.ReadMessage(context.Background())
// 		if err != nil {
// 			continue
// 		}
// 		s.LoggerImpl.Infof("Received order: ")

// 		var order models.Order
// 		err = json.Unmarshal(msg.Value, &order)
// 		if err != nil {
// 			s.LoggerImpl.Infof("Failed to unmarshal message: %v\n", err)
// 			continue
// 		}
// 		s.LoggerImpl.Infof("Received order: %+v\n", order)
// 		if err := s.CacheImpl.Append(ctx, order); err != nil {
// 			s.LoggerImpl.Infof("Failed to append order %s to cache: %v\n", order.OrderUID, err)
// 		}
// 		if err := s.StorageImpl.PutOrder(ctx, order); err != nil {
// 			s.LoggerImpl.Infof("Failed to put order %s to storage: %v\n", order.OrderUID, err)
// 		}
// 		s.LoggerImpl.Infof("Order %s processed successfully", order.OrderUID)
// 	}

// }
func (s *Service) ReadingMessages(ctx context.Context) error {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "broker:29092" // Fallback
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   strings.Split(brokers, ","), // Support multiple if needed
		Topic:     "test-topic",
		Partition: 0,
		MaxWait:   1 * time.Second,
	})
	defer reader.Close()
	s.LoggerImpl.Infof("Starting Kafka consumer...")

	for {
		select {
		case <-ctx.Done():
			s.LoggerImpl.Infof("Context cancelled, stopping message reading")
			return ctx.Err()
		default:
			// The default case ensures the loop doesn't block
		}

		msg, err := reader.ReadMessage(ctx) // Use the provided context with ReadMessage
		if err != nil {
			// Check for context cancellation error specifically
			if errors.Is(err, context.Canceled) {
				s.LoggerImpl.Infof("Context cancelled while reading message")
				return err
			}
			s.LoggerImpl.Infof("Failed to read message: %v\n", err)
			continue
		}

		var order models.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			s.LoggerImpl.Infof("Failed to unmarshal message: %v\n", err)
			continue
		}

		s.LoggerImpl.Infof("Received order: %+v\n", order)

		if err := s.CacheImpl.Append(ctx, order); err != nil {
			s.LoggerImpl.Infof("Failed to append order %s to cache: %v\n", order.OrderUID, err)
		}

		if err := s.StorageImpl.PutOrder(ctx, order); err != nil {
			s.LoggerImpl.Infof("Failed to put order %s to storage: %v\n", order.OrderUID, err)
		}
	}
}
