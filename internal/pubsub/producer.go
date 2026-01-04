package pubsub

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/google/uuid"
	"github.com/sevaergdm/event-platform/internal/events"
)

type Producer struct {
	Publisher       *pubsub.Publisher
	sequenceTracker map[string]int
	mu              sync.Mutex
}

func (s *Service) NewProducer(topicName string) *Producer {
	return &Producer{
		Publisher:       s.CreatePublisher(topicName),
		sequenceTracker: make(map[string]int),
	}
}

func (p *Producer) PublishOrderCreated(ctx context.Context, orderId, customerId string, amount float64) error {
	seq := p.getNextSequence(orderId)

	event := events.CloudEvent{
		SpecVersion:     "1.0",
		Type:            "com.ecommerce.order.created.v1",
		Source:          "/services/order-service",
		Id:              uuid.New(),
		Time:            time.Now().UTC(),
		DataContentType: "application/json",
		Data: events.EventData{
			AggregateId:    orderId,
			SequenceNumber: seq,
			CustomerId:     customerId,
			TotalAmountUsd: amount,
		},
	}
	return p.publish(ctx, event)
}

func (p *Producer) PublishOrderUpdated(ctx context.Context, orderId, customerId string, amount float64) error {
	seq := p.getNextSequence(orderId)

	event := events.CloudEvent{
		SpecVersion:     "1.0",
		Type:            "com.ecommerce.order.updated.v1",
		Source:          "/services/order-service",
		Id:              uuid.New(),
		Time:            time.Now().UTC(),
		DataContentType: "application/json",
		Data: events.EventData{
			AggregateId:    orderId,
			SequenceNumber: seq,
			CustomerId:     customerId,
			TotalAmountUsd: amount,
		},
	}
	return p.publish(ctx, event)
}

func (p *Producer) getNextSequence(aggregateId string) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.sequenceTracker[aggregateId]++
	return p.sequenceTracker[aggregateId]
}

func (p *Producer) publish(ctx context.Context, event events.CloudEvent) error {
	jsonEvent, err := json.Marshal(event)
	if err != nil {
		return err
	}

	result := p.Publisher.Publish(ctx, &pubsub.Message{Data: jsonEvent})

	_, err = result.Get(ctx)

	return err
}
