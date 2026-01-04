package main

import (
	"context"
	"log"

	"github.com/sevaergdm/event-platform/internal/config"
)

const PROJECT_NAME = "local-project"
const TOPIC_NAME = "order.events.v1"
const SUBSCRIPTION_NAME = "order.subscription.v1"
const BQ_DATASET = "orders_raw"
const BQ_EVENTS_TABLE = "events"
const BQ_AGG_TABLE = "aggregate_state"

func main() {
	ctx := context.Background()

	cfg, err := config.NewConfig(ctx, PROJECT_NAME)
	if err != nil {
		log.Fatalf("Failed to create config: %v\n", err)
	}
	defer cfg.Close()

	err = cfg.PubSub.CreateTopicAndSubscription(ctx, TOPIC_NAME, SUBSCRIPTION_NAME)
	if err != nil {
		log.Fatalf("Failed to create topic: %v\n", err)
	}

	err = cfg.BigQuery.CreateDataset(ctx, BQ_DATASET)
	if err != nil {
		log.Fatalf("Failed to create BigQuery dataset: %v\n", err)
	}

	err = cfg.BigQuery.CreateTable(ctx, BQ_DATASET, BQ_EVENTS_TABLE)
	if err != nil {
		log.Fatalf("Failed to create BigQuery table: %v\n", err)
	}

	err = cfg.BigQuery.CreateTable(ctx, BQ_DATASET, BQ_AGG_TABLE)
	if err != nil {
		log.Fatalf("Failed to create BigQuery table: %v\n", err)
	}
}
