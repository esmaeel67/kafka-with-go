package producer

import (
	"errors"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type mockProducerClient struct {
	produced []*kafka.Message
	err      error
	eventsCh chan kafka.Event
}

func newMockProducerClient() *mockProducerClient {
	return &mockProducerClient{
		eventsCh: make(chan kafka.Event),
	}
}

func (m *mockProducerClient) Produce(msg *kafka.Message, _ chan kafka.Event) error {
	if m.err != nil {
		return m.err
	}
	m.produced = append(m.produced, msg)
	return nil
}

func (m *mockProducerClient) Events() chan kafka.Event {
	return m.eventsCh
}

func TestResolveTopic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		topic        string
		defaultTopic string
		want         string
	}{
		{
			name:         "empty topic uses default",
			topic:        "",
			defaultTopic: "local_topic",
			want:         "local_topic",
		},
		{
			name:         "explicit topic is kept",
			topic:        "custom_topic",
			defaultTopic: "local_topic",
			want:         "custom_topic",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := resolveTopic(tt.topic, tt.defaultTopic)
			if got != tt.want {
				t.Fatalf("resolveTopic(%q, %q) = %q, want %q", tt.topic, tt.defaultTopic, got, tt.want)
			}
		})
	}
}

func TestProduce(t *testing.T) {
	t.Parallel()

	mock := newMockProducerClient()
	p := newKafkaProducer("orders", mock)

	p.Produce("hello kafka")

	if len(mock.produced) != 1 {
		t.Fatalf("expected 1 produced message, got %d", len(mock.produced))
	}

	msg := mock.produced[0]
	if msg.TopicPartition.Topic == nil || *msg.TopicPartition.Topic != "orders" {
		t.Fatalf("unexpected topic: %v", msg.TopicPartition.Topic)
	}
	if msg.TopicPartition.Partition != kafka.PartitionAny {
		t.Fatalf("unexpected partition: %d", msg.TopicPartition.Partition)
	}
	if string(msg.Value) != "hello kafka" {
		t.Fatalf("unexpected value: %q", msg.Value)
	}
}

func TestProduceError(t *testing.T) {
	t.Parallel()

	mock := newMockProducerClient()
	mock.err = errors.New("queue full")
	p := newKafkaProducer("orders", mock)

	p.Produce("hello kafka")

	if len(mock.produced) != 0 {
		t.Fatalf("expected no messages on error, got %d", len(mock.produced))
	}
}
