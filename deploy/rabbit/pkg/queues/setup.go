package queues

import (
    amqp "github.com/rabbitmq/amqp091-go"
)

const (
    MainQueue = "task_jobs"
    DLQ       = "task_jobs_dlq"
)

// SetupQueues объявляет основную очередь с DLQ и саму DLQ
func SetupQueues(ch *amqp.Channel) error {
    // 1. Сначала объявляем DLQ (она должна существовать до того, как мы укажем её в аргументах основной очереди)
    _, err := ch.QueueDeclare(
        DLQ,
        true,  // durable
        false, // delete when unused
        false, // exclusive
        false, // no-wait
        nil,   // args
    )
    if err != nil {
        return err
    }

    // 2. Основная очередь с аргументом dead-letter-exchange (используем стандартный DLX)
    args := amqp.Table{
        "x-dead-letter-exchange":    "",
        "x-dead-letter-routing-key": DLQ,
    }
    _, err = ch.QueueDeclare(
        MainQueue,
        true,  // durable
        false, // delete when unused
        false, // exclusive
        false, // no-wait
        args,
    )
    return err
}
