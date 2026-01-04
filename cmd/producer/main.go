package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/sevaergdm/event-platform/internal/config"
	"github.com/sevaergdm/event-platform/internal/events"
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

	publisher := cfg.PubSub.CreatePublisher(TOPIC_NAME)
	defer publisher.Stop()

	message := events.CloudEvent{
		SpecVersion:     "1.0",
		Type:            "com.ecommerce.order.created.v1",
		Source:          "/services/order-service",
		Id:              uuid.New(),
		Time:            time.Now().UTC(),
		DataContentType: "application/json",
		Data: events.EventData{
			AggregateId:    "order_12345",
			SequenceNumber: 1,
			CustomerId:     "cust_789",
			TotalAmountUsd: 59.98,
		},
	}

	msgId, err := events.PublishEvent(ctx, publisher, message)
	if err != nil {
		log.Fatalf("unable to publish message: %v", err)
	}

	fmt.Printf("Successfully published message with Id %s\n", msgId)

	msgId2, err := events.PublishEvent(ctx, publisher, message)
	if err != nil {
		log.Fatalf("unable to publish message: %v", err)
	}

	fmt.Printf("Successfully published message with Id %s\n", msgId2)

}
