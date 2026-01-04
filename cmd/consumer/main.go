package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/sevaergdm/event-platform/internal/bigquery"
	"github.com/sevaergdm/event-platform/internal/cache"
	"github.com/sevaergdm/event-platform/internal/config"
	"github.com/sevaergdm/event-platform/internal/events"
)

const PROJECT_NAME = "local-project"
const TOPIC_NAME = "order.events.v1"
const SUBSCRIPTION_NAME = "order.subscription.v1"
const BQ_DATASET = "orders_raw"
const BQ_EVENTS_TABLE = "events"

func main() {
	ctx := context.Background()

	cfg, err := config.NewConfig(ctx, PROJECT_NAME)
	if err != nil {
		log.Fatalf("Unable to create config: %v", err)
	}
	defer cfg.Close()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	subscription, err := cfg.PubSub.GetSubscription(ctx, SUBSCRIPTION_NAME)
	if err != nil {
		log.Fatalf("unable to get subscription: %v", err)
	}

	subscriber := cfg.PubSub.CreateSubscriber(subscription)

	errChan := make(chan error, 1)
	eventCache := cache.NewCache(time.Hour * 48)

	go func() {
		log.Println("Starting to listen for messages...")
		if err := subscriber.Receive(subCtx, func(ctx context.Context, m *pubsub.Message) {
			log.Printf("Got message with ID: %s\n", m.ID)
			log.Printf("Message data: %s\n", m.Data)

			eventData, pErr := events.ParseEvent(m.Data)
			if pErr != nil {
				log.Printf("Failed to parse event: %v\n", pErr)
				m.Nack()
				return
			}

			if eventCache.CheckAndMarkSeen(eventData.Id.String()) {
				log.Printf("Duplicate event %s, skipping\n", eventData.Id)
				m.Ack()
				log.Printf("Message acknowledged\n")
				return
			}

			formattedEvent := bigquery.FormatBigQueryInsert(eventData)
			if err := cfg.BigQuery.InsertRow(ctx, BQ_DATASET, BQ_EVENTS_TABLE, &formattedEvent); err != nil {
				log.Printf("Failed to insert event into Bigquery: %v\n", err)
				m.Nack()
				return
			}
			log.Printf("Event inserted into BigQuery\n")

			eventCache.Add(eventData.Id.String())
			m.Ack()
			log.Printf("Message acknowledged\n")

		}); err != nil {
			select {
			case errChan <- err:
			default:
			}
		}
	}()

	go func() {
		ticker := time.NewTicker(time.Minute * 5)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				log.Println("Removing old messages...")
				removedEvents := eventCache.RemoveExpired()
				if removedEvents > 0 {
					log.Printf("%d events removed from the cache\n", removedEvents)
				}
			case <-subCtx.Done():
				return
			}
		}
	}()

	log.Println("Consumer is running, press Ctrl+C to shutdown...")

	select {
	case <-sigChan:
		log.Println("Received shutdown signal, cleaning up...")
	case err := <-errChan:
		log.Printf("Error from consumer: %v\n", err)
	}

	cancel()

	log.Println("Waiting for in-flight messages to complete...")
	time.Sleep(2 * time.Second)

	log.Println("Shutdown complete")
}
