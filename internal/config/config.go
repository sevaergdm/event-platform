package config

import (
	"context"
	"os"

	"github.com/sevaergdm/event-platform/internal/bigquery"
	"github.com/sevaergdm/event-platform/internal/pubsub"
)

type Config struct {
	PubSub    *pubsub.Service
	BigQuery  *bigquery.Service
	ProjectId string
}

func NewConfig(ctx context.Context, projectId string) (*Config, error) {
	if os.Getenv("PUBSUB_EMULATOR_HOST") == "" {
		os.Setenv("PUBSUB_EMULATOR_HOST", "localhost:8085") 
	}

	if os.Getenv("BIGQUERY_EMULATOR_HOST") == "" {
		os.Setenv("BIGQUERY_EMULATOR_HOST", "localhost:9060") 
	}

	ps, err := pubsub.NewService(ctx, projectId)
	if err != nil {
		return nil, err
	}

	bq, err := bigquery.NewService(ctx, projectId)
	if err != nil {
		return nil, err
	}

	return &Config{
		PubSub:    ps,
		BigQuery:  bq,
		ProjectId: projectId,
	}, nil
}

func (c *Config) Close() error {
	if err := c.PubSub.Close(); err != nil {
		return err
	}
	return c.BigQuery.Close()
}
