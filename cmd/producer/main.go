package main

import (
	"context"
	"log"

	"github.com/sevaergdm/event-platform/internal/config"
)

const PROJECT_NAME = "local-project"
const TOPIC_NAME = "order.events.v1"

func main() {
	ctx := context.Background()

	cfg, err := config.NewConfig(ctx, PROJECT_NAME)
	if err != nil {
		log.Fatalf("Unable to create config: %v", err)
	}
	defer cfg.Close()

	producer := cfg.PubSub.NewProducer(TOPIC_NAME)
	defer producer.Publisher.Stop()

	if err := producer.PublishOrderCreated(ctx, "order_123", "cust_1", 100.0); err != nil {
		log.Fatalf("failed to publish event: %v", err)
	}
	log.Printf("Successfully published message\n")

	if err := producer.PublishOrderUpdated(ctx, "order_123", "cust_1", 150.0); err != nil {
		log.Fatalf("failed to publish event: %v", err)
	}
	log.Printf("Successfully published message\n")

	if err := producer.PublishOrderUpdated(ctx, "order_123", "cust_1", 200.0); err != nil {
		log.Fatalf("failed to publish event: %v", err)
	}
	log.Printf("Successfully published message\n")

	if err := producer.PublishOrderCreated(ctx, "order_456", "cust_2", 50.0); err != nil {
		log.Fatalf("failed to publish event: %v", err)
	}
	log.Printf("Successfully published message\n")

	log.Printf("All messages published!\n")

}
