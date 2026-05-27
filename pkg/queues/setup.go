package queues

import (
    amqp "github.com/rabbitmq/amqp091-go"
)

const (
    MainQueue = "task_jobs"
    DLQ       = "task_jobs_dlq"
)

func SetupQueues(ch *amqp.Channel) error {
    // DLQ
    _, err := ch.QueueDeclare(DLQ, true, false, false, false, nil)
    if err != nil {
        return err
    }
    // Основная очередь с DLQ
    args := amqp.Table{
        "x-dead-letter-exchange":    "",
        "x-dead-letter-routing-key": DLQ,
    }
    _, err = ch.QueueDeclare(MainQueue, true, false, false, false, args)
    return err
}
