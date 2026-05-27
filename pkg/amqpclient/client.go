package amqpclient

import (
    "log"
    amqp "github.com/rabbitmq/amqp091-go"
)

func MustConnect(url string) *amqp.Connection {
    conn, err := amqp.Dial(url)
    if err != nil {
        log.Fatalf("Failed to connect to RabbitMQ: %v", err)
    }
    return conn
}

func DeclareQueue(ch *amqp.Channel, name string, durable bool, args amqp.Table) (amqp.Queue, error) {
    return ch.QueueDeclare(
        name,    // name
        durable, // durable
        false,   // delete when unused
        false,   // exclusive
        false,   // no-wait
        args,    // arguments
    )
}
