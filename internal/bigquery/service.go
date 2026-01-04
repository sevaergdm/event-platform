package bigquery

import (
	"context"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/sevaergdm/event-platform/internal/events"
	"google.golang.org/api/option"
)

type OrdersRawEvent struct {
	EventId                string           `bigquery:"event_id"`
	EventType              string           `bigquery:"event_type"`
	EventSource            string           `bigquery:"event_source"`
	EventTime              time.Time        `bigquery:"event_time"`
	IngestionTime          time.Time        `bigquery:"ingestion_time"`
	AggregateId            string           `bigquery:"aggregate_id"`
	Data                   events.EventData `bigquery:"data"`
	SequenceNumber				 int							`bigquery:"sequence_number"`
	IsLateArrival          bool             `bigquery:"is_late_arrival"`
	ProcessingDelaySeconds int              `bigquery:"processing_delay_seconds"`
}

type AggregateState struct {
	AggregateId        string    `bigquery:"aggregate_id"`
	LastSequenceNumber int       `bigquery:"last_sequence_number"`
	LastEventId        string    `bigquery:"last_event_id"`
	LastEventTime      time.Time `bigquery:"last_event_time"`
	TotalEvents        int       `bigquery:"total_events"`
	UpdatedAt          time.Time `bigquery:"updated_at"`
}

type Service struct {
	client    *bigquery.Client
	projectId string
}

func NewService(ctx context.Context, projectId string) (*Service, error) {
	client, err := bigquery.NewClient(ctx, projectId,
		option.WithEndpoint("http://localhost:9050/bigquery/v2/"),
		option.WithoutAuthentication(),
	)
	if err != nil {
		return nil, err
	}

	return &Service{client: client, projectId: projectId}, nil
}

func (s *Service) Close() error {
	return s.client.Close()
}

func (s *Service) CreateDataset(ctx context.Context, datasetName string) error {
	dataset := s.client.Dataset(datasetName)

	if _, err := dataset.Metadata(ctx); err == nil {
		return nil
	}

	if err := dataset.Create(ctx, nil); err != nil {
		return err
	}
	return nil
}

func (s *Service) CreateTable(ctx context.Context, datasetName, tableName string) error {
	tableRef := s.client.Dataset(datasetName).Table(tableName)

	if _, err := tableRef.Metadata(ctx); err == nil {
		return nil
	}

	tableSchema, err := bigquery.InferSchema(OrdersRawEvent{})
	if err != nil {
		return err
	}

	if err := tableRef.Create(ctx, &bigquery.TableMetadata{Schema: tableSchema}); err != nil {
		return err
	}
	return nil
}

func (s *Service) InsertRow(ctx context.Context, datasetName, tableName string, data *OrdersRawEvent) error {
	tableRef := s.client.Dataset(datasetName).Table(tableName)

	tableInserter := tableRef.Inserter()
	if err := tableInserter.Put(ctx, data); err != nil {
		return err
	}
	return nil
}

func FormatBigQueryInsert(event events.CloudEvent) OrdersRawEvent {
	now := time.Now().UTC()
	processingDelay := int(now.Sub(event.Time).Seconds())

	return OrdersRawEvent{
		EventId:                event.Id.String(),
		EventType:              event.Type,
		EventSource:            event.Source,
		EventTime:              event.Time,
		IngestionTime:          now,
		AggregateId:            event.Data.AggregateId,
		Data:                   event.Data,
		IsLateArrival:          processingDelay > 7200,
		ProcessingDelaySeconds: processingDelay,
	}
}
