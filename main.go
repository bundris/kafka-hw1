package main

import (
	"fmt"
	"kafka-hw1/consumer"
	"kafka-hw1/producer"
	"log"
	"os"
	"os/signal"

	"github.com/joho/godotenv"
)

func main() {
	err := godotenv.Load(".env")
	if err != nil {
		fmt.Println("No .env file found")
	}
	go producer.RunProducer()
	go consumer.RunSingleConsumer()
	go consumer.RunBatchConsumer()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	log.Println("Exit app")
}
