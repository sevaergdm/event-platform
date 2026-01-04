package pubsub

import (
	"context"
	"fmt"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Service struct {
	client    *pubsub.Client
	projectId string
}

func NewService(ctx context.Context, projectId string) (*Service, error) {
	client, err := pubsub.NewClient(ctx, projectId)
	if err != nil {
		return nil, fmt.Errorf("Unable to create pubsub client: %v\n", err)
	}
	return &Service{client: client, projectId: projectId}, nil
}

func (s *Service) CreateTopicAndSubscription(ctx context.Context, topicName, subscriptionName string) error {
	topicId := fmt.Sprintf("projects/%s/topics/%s", s.projectId, topicName)
	topic, err := s.client.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{Topic: topicId})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			_, err = s.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicId})
			if err != nil {
				return err
			} else {
				return err
			}
		}
	}

	subscriptionId := fmt.Sprintf("projects/%s/subscriptions/%s", s.projectId, subscriptionName)
	_, err = s.client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{
		Subscription: subscriptionId,
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			_, err = s.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
				Name:  subscriptionId,
				Topic: topic.Name,
			})
		} else {
			return err
		}
	}

	return nil
}

func (s *Service) CreatePublisher(topicName string) *pubsub.Publisher {
	return s.client.Publisher(topicName)
}

func (s *Service) Close() error {
	return s.client.Close()
}

func (s *Service) GetSubscription(ctx context.Context, subscriptionName string) (*pubsubpb.Subscription, error) {
	subscriptionId := fmt.Sprintf("projects/%s/subscriptions/%s", s.projectId, subscriptionName)
	subscription, err := s.client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{
		Subscription: subscriptionId,
	})
	if err != nil {
		return nil, err
	}

	return subscription, nil
}

func (s *Service) CreateSubscriber(subscription *pubsubpb.Subscription) *pubsub.Subscriber {
	return s.client.Subscriber(subscription.Name)
}
