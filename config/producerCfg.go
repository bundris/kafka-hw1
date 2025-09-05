package config

import (
	"github.com/confluentinc/confluent-kafka-go/kafka"
)

func GetProducerConfig() *kafka.ConfigMap {
	bootstrap := getenv("PR_BOOTSTRAP_SERVERS", "localhost:9092")
	retries := getenvInt("PR_RETRIES", 5)
	return &kafka.ConfigMap{
		"bootstrap.servers": bootstrap,
		"acks":              "all",   // сколько реплик должны подтвердить прием сообщения
		"retries":           retries, // сколько раз попытаемся добавить задачу в очередь
	}
}

func GetProducerTopic() string {
	return getenv("PR_TOPIC", "uppercase")
}

func GetProducerMsgRate() int {
	return getenvInt("PR_MSG_RATE", 60)
}
