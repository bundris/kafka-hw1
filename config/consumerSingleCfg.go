package config

import (
	"os"
	"strconv"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

func GetSingleConsumerConfig() *kafka.ConfigMap {
	bootstrap := getenv("SC_BOOTSTRAP_SERVERS", "localhost:9092")
	group := getenv("SC_GROUP_ID", "single-consumer-group")
	autoCommit := getenvBool("SC_AUTO_COMMIT", true)

	return &kafka.ConfigMap{
		"bootstrap.servers":  bootstrap,
		"group.id":           group,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": autoCommit,
	}
}

func GetSingleTopic() string {
	return getenv("SC_TOPIC", "uppercase")
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return def
}

func getenvBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}
