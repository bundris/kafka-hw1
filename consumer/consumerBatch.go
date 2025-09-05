package consumer

import (
	"encoding/json"
	"strings"

	"kafka-hw1/config"
	"kafka-hw1/message"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/fatih/color"
)

func RunBatchConsumer() {
	cfg := config.GetBatchConsumerConfig()
	topic, minBatch := config.GetBatchSettings()

	c, err := kafka.NewConsumer(cfg)
	if err != nil {
		color.Blue("Failed to create batch consumer: %s", err)
	}
	defer c.Close()

	color.Blue("Batch consumer started")
	err = c.Subscribe(topic, nil)
	if err != nil {
		color.Blue("Failed to subscribe: %s", err)
	}
	color.Blue("Batch consumer subscribed to %s", topic)

	buffer := make([][]byte, 0, minBatch)
	for {
		ev := c.Poll(200)
		if ev == nil {
			continue
		}
		switch e := ev.(type) {
		case *kafka.Message:
			buffer = append(buffer, e.Value)
			if len(buffer) < minBatch {
				continue
			}
			for _, msg := range buffer {
				var m message.Message
				if err := json.Unmarshal(msg, &m); err != nil {
					color.Blue("Batch consumer deserialization error: %s", err)
					continue
				}
				upper := strings.ToUpper(m.Text)
				color.Blue("Batch consumer processed: %s", upper)
			}
			if _, err := c.Commit(); err != nil {
				color.Blue("Commit error: %s", err)
			}
			buffer = buffer[:0]
		case kafka.Error:
			color.Blue("Batch consumer error: %s", e)
		default:
			color.Blue("Something weird happened")
		}
	}
}
