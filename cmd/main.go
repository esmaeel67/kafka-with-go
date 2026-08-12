package main

import (
	"fmt"
	"time"

	"github.com/esmaeel67/kafka-with-go/internal/consumer"
	"github.com/esmaeel67/kafka-with-go/internal/producer"
	"github.com/esmaeel67/kafka-with-go/internal/shared"
)

const kafkaBootstrapServers = "localhost:9092"

type Server struct {
	producer *producer.KafkaProducer
	consumer *consumer.KafkaConsumer
	msgCh    chan string
}

func NewServer() *Server {
	shared.BootstrapServers = kafkaBootstrapServers

	msgCH := make(chan string, 64)
	c, err := consumer.NewKafkaConsumer(msgCH)
	if err != nil {
		panic(err)
	}

	return &Server{
		producer: producer.NewKafkaProducer(""),
		consumer: c,
		msgCh:    msgCH,
	}
}

func (s *Server) produceMsg() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	id := 0
	for t := range ticker.C {
		msg := fmt.Sprintf("Hello from kafka, msgID = %d, ts = %s", id, t.Format("15:20:20"))
		s.producer.Produce(msg)
		id++
	}

}

func (s *Server) handleMsg(msg string) {
	// db operation
	fmt.Printf("received msg = %s \n", msg)
}

func main() {
	s := NewServer()
	go s.produceMsg()
	for msg := range s.msgCh {
		go s.handleMsg(msg)
	}
}
