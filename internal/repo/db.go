package repo

import (
	"math/rand/v2"
	"time"

	"github.com/jmoiron/sqlx"
)

func getDBConnString() string {
	return "host=localhost port=5432 user=user password=pass dbname=kafka_db sslmode=disable"
}

func NewDBConn() (*sqlx.DB, error) {
	db, err := sqlx.Connect("postgres", getDBConnString())
	if err != nil {
		return nil, err
	}

	return db, nil
}

var seed = rand.NewPCG(uint64(time.Now().UnixNano()), uint64(time.Now().UnixNano()))

var seededRand *rand.Rand = rand.New(seed)

var charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func GenerateRandomString(length int) string {
	b := make([]byte, length)
	for i := range b {
		b[i] = charset[seededRand.IntN(len(charset))]
	}
	return string(b)
}
