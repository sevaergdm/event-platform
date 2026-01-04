package events

import (
	"context"
	"encoding/json"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/google/uuid"
)

type CloudEvent struct {
	SpecVersion     string    `json:"specversion"`
	Type            string    `json:"type"`
	Source          string    `json:"source"`
	Id              uuid.UUID `json:"id"`
	Time            time.Time `json:"time"`
	DataContentType string    `json:"datacontenttype"`
	Data            EventData `json:"data"`
}

type EventData struct {
	AggregateId    string  `json:"aggregateId"`
	SequenceNumber int     `json:"sequenceNumber"`
	CustomerId     string  `json:"customerId"`
	TotalAmountUsd float64 `json:"totalAmountUsd"`
}

func ParseEvent(eventData []byte) (CloudEvent, error) {
	var event CloudEvent
	err := json.Unmarshal(eventData, &event)
	if err != nil {
		return CloudEvent{}, err
	}
	return event, nil
}

func PublishEvent(ctx context.Context, publisher *pubsub.Publisher, message CloudEvent) (string, error) {
	jsonMessage, err := json.Marshal(message)
	if err != nil {
		return "", err
	}
	result := publisher.Publish(ctx, &pubsub.Message{Data: []byte(jsonMessage)})

	messageId, err := result.Get(ctx)

	return messageId, nil
}
