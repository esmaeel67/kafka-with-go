package shared

type KafkaConfig struct {
	Topic         string
	ConsumerGroup string
	Host          string
}

var BootstrapServers = "localhost:9092"

func NewKafkaConfig() *KafkaConfig {
	return &KafkaConfig{
		Topic:         "local_topic",
		ConsumerGroup: "local_cg",
		Host:          BootstrapServers,
	}
}
