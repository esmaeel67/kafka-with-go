package producer

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/esmaeel67/kafka-with-go/internal/shared"
)

type producerClient interface {
	Produce(msg *kafka.Message, deliveryChan chan kafka.Event) error
	Events() chan kafka.Event
}

type KafkaProducer struct {
	producer producerClient
	topic    string
}

func resolveTopic(topic, defaultTopic string) string {
	if topic == "" {
		return defaultTopic
	}
	return topic
}

func newKafkaProducer(topic string, client producerClient) *KafkaProducer {
	p := &KafkaProducer{
		producer: client,
		topic:    topic,
	}

	go p.handleDeliveryEvents()

	return p
}

func NewKafkaProducer(topic string) *KafkaProducer {
	cfg := shared.NewKafkaConfig()
	topic = resolveTopic(topic, cfg.Topic)

	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": cfg.Host,
	})
	if err != nil {
		panic(err)
	}

	return newKafkaProducer(topic, p)
}

func (p *KafkaProducer) handleDeliveryEvents() {
	for e := range p.producer.Events() {
		switch ev := e.(type) {
		case *kafka.Message:
			if ev.TopicPartition.Error != nil {
				fmt.Printf("Delivered failed: %v\n", ev.TopicPartition)
			} else {
				fmt.Printf("Delivered message to %v\n", ev.TopicPartition)
			}
		}
	}
}

func (p *KafkaProducer) Produce(msg string) {
	err := p.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &p.topic, Partition: kafka.PartitionAny},
		Value:          []byte(msg),
	}, nil)

	if err != nil {
		fmt.Printf("error producing msg := %v \n", err)
	}
}
