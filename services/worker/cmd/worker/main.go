package main

import (
    "context"
    "encoding/json"
    "log"
    "os"
    "time"

    amqp "github.com/rabbitmq/amqp091-go"

    "example.com/pz14-queue/pkg/amqpclient"
    "example.com/pz14-queue/pkg/jobs"
    "example.com/pz14-queue/pkg/queues"
    "example.com/pz14-queue/pkg/store"
)

const maxAttempts = 3

func processTask(job jobs.TaskJob) error {
    time.Sleep(2 * time.Second)
    if job.TaskID == "t_fail" {
        return &jobError{msg: "simulated processing error"}
    }
    return nil
}

type jobError struct{ msg string }

func (e *jobError) Error() string { return e.msg }

func main() {
    rabbitURL := os.Getenv("RABBIT_URL")
    if rabbitURL == "" {
        rabbitURL = "amqp://guest:guest@localhost:5672/"
    }

    conn := amqpclient.MustConnect(rabbitURL)
    defer conn.Close()

    ch, err := conn.Channel()
    if err != nil {
        log.Fatal("Failed to open channel:", err)
    }
    defer ch.Close()

    if err := queues.SetupQueues(ch); err != nil {
        log.Fatal("Failed to setup queues:", err)
    }

    if err := ch.Qos(1, 0, false); err != nil {
        log.Fatal("Failed to set QoS:", err)
    }

    msgs, err := ch.Consume(queues.MainQueue, "", false, false, false, false, nil)
    if err != nil {
        log.Fatal("Failed to register consumer:", err)
    }

    processedStore := store.NewProcessedStore()
    log.Println("Worker started, waiting for jobs...")

    for d := range msgs {
        var job jobs.TaskJob
        if err := json.Unmarshal(d.Body, &job); err != nil {
            log.Printf("Bad message: %v", err)
            d.Nack(false, false)
            continue
        }

        log.Printf("Received job: task_id=%s attempt=%d msg_id=%s", job.TaskID, job.Attempt, job.MessageID)

        if processedStore.Exists(job.MessageID) {
            log.Printf("Duplicate message %s, ack and skip", job.MessageID)
            d.Ack(false)
            continue
        }

        err := processTask(job)
        if err == nil {
            processedStore.MarkDone(job.MessageID)
            d.Ack(false)
            log.Printf("Job %s processed successfully", job.MessageID)
            continue
        }

        log.Printf("Processing error for %s: %v", job.MessageID, err)

        if job.Attempt < maxAttempts {
            job.Attempt++
            body, _ := json.Marshal(job)
            pubErr := ch.PublishWithContext(
                context.Background(), // исправлено: вместо d используем context.Background()
                "",
                queues.MainQueue,
                false, false,
                amqp.Publishing{
                    ContentType:  "application/json",
                    DeliveryMode: amqp.Persistent,
                    Body:         body,
                },
            )
            if pubErr != nil {
                log.Printf("Failed to republish job %s: %v", job.MessageID, pubErr)
                d.Nack(false, true)
                continue
            }
            log.Printf("Job %s re-queued with attempt %d", job.MessageID, job.Attempt)
            d.Ack(false)
            continue
        }

        // Превышено число попыток – отправляем в DLQ
        body, _ := json.Marshal(job)
        pubErr := ch.PublishWithContext(
            context.Background(),
            "",
            queues.DLQ,
            false, false,
            amqp.Publishing{
                ContentType:  "application/json",
                DeliveryMode: amqp.Persistent,
                Body:         body,
            },
        )
        if pubErr != nil {
            log.Printf("Failed to send to DLQ: %v", pubErr)
            d.Nack(false, true)
            continue
        }
        log.Printf("Job %s moved to DLQ after %d attempts", job.MessageID, maxAttempts)
        d.Ack(false)
    }
}
