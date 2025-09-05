package consumer

import (
	"encoding/json"
	"kafka-hw1/config"
	"kafka-hw1/message"
	"strings"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/fatih/color"
)

func RunSingleConsumer() {
	cfg := config.GetSingleConsumerConfig()
	topic := config.GetSingleTopic()

	c, err := kafka.NewConsumer(cfg)
	if err != nil {
		color.Green("Failed to create consumer: %s", err)
	}
	defer c.Close()

	color.Green("Single consumer started")
	err = c.Subscribe(topic, nil)
	if err != nil {
		color.Green("Failed to subscribe: %s", err)
	}

	color.Green("Single consumer subscribed to %s", topic)
	for {
		ev := c.Poll(100)
		if ev == nil {
			continue
		}
		switch e := ev.(type) {
		case *kafka.Message:
			var m message.Message
			if err := json.Unmarshal(e.Value, &m); err != nil {
				color.Green("Single consumer deserialization error: %s", string(e.Value))
				continue
			}
			upper := strings.ToUpper(m.Text)
			color.Green("Single consumer processed: %s", upper)
		case kafka.Error:
			color.Green("Single consumer error: %s", e)
		default:
		}
	}
}
