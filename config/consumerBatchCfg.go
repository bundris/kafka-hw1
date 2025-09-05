package config

import (
	"github.com/confluentinc/confluent-kafka-go/kafka"
)

func GetBatchConsumerConfig() *kafka.ConfigMap {
	bootstrap := getenv("BC_BOOTSTRAP_SERVERS", "localhost:9092")
	group := getenv("BC_GROUP_ID", "1")
	autoCommit := getenvBool("BC_AUTO_COMMIT", false)
	fetchMinBytes := getenvInt("BC_FETCH_MIN_BYTES", 1)
	fetchWaitMaxMs := getenvInt("BC_FETCH_WAIT_MAX_MS", 500)

	return &kafka.ConfigMap{
		"bootstrap.servers":  bootstrap,      // к каким брокерам можно обращаться
		"group.id":           group,          // к какой группе относится консьюмер
		"auto.offset.reset":  "earliest",     // откуда начинать читать сообщения из топика
		"enable.auto.commit": autoCommit,     // вручную или автоматом делать коммит и выполнять offset
		"fetch.min.bytes":    fetchMinBytes,  // сколько байт минимум читаем из топика
		"fetch.wait.max.ms":  fetchWaitMaxMs, // сколько времени ждем пока появится сообщение или накопятся байты
	}
}

func GetBatchSettings() (topic string, minBatchSize int) {
	topic = getenv("BC_TOPIC", "uppercase")
	minBatchSize = getenvInt("BC_MIN_BATCH_SIZE", 10)
	return
}
