package main

import (
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

// SetInitialOffset requires RabbitMQ 4.4.0 or more.

func CheckErr(err error) {
	if err != nil {
		fmt.Printf("%s ", err)
		os.Exit(1)
	}
}

func main() {
	fmt.Println("Initial Offset example")
	fmt.Println("Connecting to RabbitMQ streaming ...")

	env, err := stream.NewEnvironment(
		stream.NewEnvironmentOptions().
			SetHost("localhost").
			SetPort(5552).
			SetUser("guest").
			SetPassword("guest"))
	CheckErr(err)

	// The first message published to this new stream gets offset 1_000_000 instead of 0.
	// This is useful, for example, when a stream replaces an older one and the offsets must keep growing.
	const initialOffset = int64(1_000_000)
	streamName := uuid.New().String()
	err = env.DeclareStream(streamName,
		stream.NewStreamOptions().
			SetMaxLengthBytes(stream.ByteCapacity{}.GB(2)).
			SetInitialOffset(initialOffset))
	CheckErr(err)

	producer, err := env.NewProducer(streamName, nil)
	CheckErr(err)

	const messagesToSend = 10
	for i := range messagesToSend {
		err := producer.Send(amqp.NewMessage([]byte("hello_world_" + strconv.Itoa(i))))
		CheckErr(err)
	}

	var counter int32
	handleMessages := func(consumerContext stream.ConsumerContext, message *amqp.Message) {
		fmt.Printf("offset: %d, message: %s\n", consumerContext.Consumer.GetOffset(), message.GetData())
		atomic.AddInt32(&counter, 1)
	}

	// First() starts from the first message in the stream, so the first offset printed is 1_000_000
	consumer, err := env.NewConsumer(streamName,
		handleMessages,
		stream.NewConsumerOptions().
			SetOffset(stream.OffsetSpecification{}.First()))
	CheckErr(err)

	// You can also start from an absolute offset in the new range
	consumerFromOffset, err := env.NewConsumer(streamName,
		func(consumerContext stream.ConsumerContext, message *amqp.Message) {
			fmt.Printf("[from offset %d] offset: %d, message: %s\n",
				initialOffset+5, consumerContext.Consumer.GetOffset(), message.GetData())
		},
		stream.NewConsumerOptions().
			SetOffset(stream.OffsetSpecification{}.Offset(initialOffset+5)))
	CheckErr(err)

	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&counter) < messagesToSend && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	fmt.Printf("consumed %d messages\n", atomic.LoadInt32(&counter))

	err = producer.Close()
	CheckErr(err)
	err = consumer.Close()
	CheckErr(err)
	err = consumerFromOffset.Close()
	CheckErr(err)
	err = env.DeleteStream(streamName)
	CheckErr(err)
	err = env.Close()
	CheckErr(err)
}
