package main

import (
	"context"
	"encoding/json"
	"fmt"
	"wb/internal/models"

	"github.com/segmentio/kafka-go"
)

func main() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{"localhost:9092"},
		Topic:     "test-topic",
		Partition: 0,
	})

	defer reader.Close()
	fmt.Println("Starting Kafka consumer...")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Printf("Failed to read message: %v\n", err)
			continue
		}

		var order models.Order
		err = json.Unmarshal(msg.Value, &order)
		if err != nil {
			fmt.Printf("Failed to unmarshal message: %v\n", err)
			continue
		}
		fmt.Printf("Received order: %+v\n", order)

		// fmt.Printf("Received: %s (Partition: %d, Offset: %d)\n", string(msg.Value), msg.Partition, msg.Offset)

	}
}
