package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/esmaeel67/kafka-with-go/internal/consumer"
	"github.com/esmaeel67/kafka-with-go/internal/producer"
	"github.com/esmaeel67/kafka-with-go/internal/repo"
	"github.com/esmaeel67/kafka-with-go/internal/shared"
	"github.com/jmoiron/sqlx"
)

const kafkaBootstrapServers = "localhost:9092"

type Server struct {
	producer  *producer.KafkaProducer
	consumer  *consumer.KafkaConsumer
	msgCh     chan *shared.Message
	eventRepo *repo.EventRepo
}

func NewServer(eventRepo *repo.EventRepo) *Server {
	shared.BootstrapServers = kafkaBootstrapServers

	msgCH := make(chan *shared.Message, 64)
	c, err := consumer.NewKafkaConsumer(msgCH)
	if err != nil {
		panic(err)
	}

	return &Server{
		producer:  producer.NewKafkaProducer(""),
		consumer:  c,
		msgCh:     msgCH,
		eventRepo: eventRepo,
	}
}

func (s *Server) produceMsg() {
	ticker := time.NewTicker(time.Second * 5)
	defer ticker.Stop()

	for range ticker.C {
		msg := repo.NewEvent()
		//  fmt.Sprintf("Hello from kafka, msgID = %d, ts = %s", id, t.Format("15:20:20"))
		b, err := json.Marshal(msg)
		if err != nil {
			panic("unable to Marshal")
		}
		s.producer.Produce(b)
	}

}

func (s *Server) handleMsg(msg *shared.Message) {
	// db operation
	ctx := context.Background()
	rand := rand.Intn(5)
	time.Sleep(time.Duration(rand + 1))
	_, err := s.saveToDB(ctx, msg)
	if err != nil {
		fmt.Printf("db err = %v \n", err)
	}
}

// 1. do we need to get -> NO
// 2. do we lock db, higher isolation level -> NO
// ctx  + tx -> YES
func (s *Server) saveToDB(ctx context.Context, msg *shared.Message) (string, error) {
	return repo.TxClosure(ctx, s.eventRepo, func(ctx context.Context, tx *sqlx.Tx) (string, error) {
		fmt.Printf("Starting DB operation for OFFSET = %d, EventID = %s \n", msg.Metadata.Offset, msg.Event.EventId)

		//TODO -> how to handle insert error
		defer s.consumer.MarkAsComplete(msg.Metadata)

		// business logic
		event := s.eventRepo.Get(ctx, tx, msg.Event.EventId)
		if event != nil {
			eMsg := fmt.Sprintf("offset = %d, eventID %s already existing->skipping", msg.Metadata.Offset, msg.Event.EventId)
			return "", errors.New(eMsg)
		}

		id, err := s.eventRepo.Insert(ctx, tx, msg.Event)
		if err != nil {
			return "", err
		}

		fmt.Printf("Insert Success, EventID = %s, Offset= %d \n", id, msg.Metadata.Offset)
		return id, nil
	})
}

func main() {
	db, err := repo.NewDBConn()
	if err != nil {
		panic(err)
	}

	er := repo.NewEventRepo(db)

	s := NewServer(er)
	go s.produceMsg()
	for msg := range s.msgCh {
		go s.handleMsg(msg)
	}
}
