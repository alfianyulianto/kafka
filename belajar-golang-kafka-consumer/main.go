package main

import (
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	config := &kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092", // INFO : informasi lokasi server kafka kita
		"group.id":          "golang",         // INFO : nama consumer group

		// INFO : jika offset tidak ditemukan, mulai dari mana
		// INFO : earliest = mulai dari awal, latest = mulai dari akhir, none = error jika tidak ditemukan
		// INFO : earliest sama dengan --from-beginning
		"auto.offset.reset": "earliest",
	}

	consumer, err := kafka.NewConsumer(config)
	if err != nil {
		panic(err)
	}
	defer consumer.Close()

	err = consumer.Subscribe("helloworld", nil)
	if err != nil {
		panic(err)
	}

	// INFO : kenapa ini looping yang tidak berhenti karena nanti jika error maka kita tetap ingin mencoba untuk membaca pesan yang lain, jadi tidak langsung berhenti
	for {
		message, err := consumer.ReadMessage(1 * time.Second)
		if err == nil {
			fmt.Printf("Received message: %s\n", message.Value)
		} else {
			fmt.Printf("Consumer error: %s\n", err)
		}
	}
}
