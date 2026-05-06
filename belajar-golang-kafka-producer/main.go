package main

import (
	"fmt"
	"strconv"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	var config *kafka.ConfigMap = &kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
	}

	producer, err := kafka.NewProducer(config)
	if err != nil {
		panic(err)
	}
	defer producer.Close()

	topic := "helloworld"

	for i := 0; i < 10; i++ {
		fmt.Printf("send message to kafka %d\n", i)
		message := kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic: &topic,

				// INFO : kita gunakan kafka.PartitionAny karena jika kita menyebutkan Partition: 0 maka akan selalu mengirim pesan ke partition 0, sedangkan jika kita menggunakan kafka.PartitionAny maka akan mengirim pesan ke partition yang tersedia secara acak
				Partition: kafka.PartitionAny,
			},

			// INFO : kita gunakan strconv.Itoa(i) untuk mengubah integer i menjadi string, kemudian kita ubah string tersebut menjadi byte slice dengan []byte()
			Key:   []byte(strconv.Itoa(i)),
			Value: []byte(fmt.Sprintf("Hello World %d", i)),
		}
		err = producer.Produce(&message, nil)
		if err != nil {
			panic(err)
		}
	}
	producer.Flush(5 * 1000)
}
