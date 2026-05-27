package main

import (
    "context"
    "encoding/json"
    "log"
    "net/http"
    "os"

    amqp "github.com/rabbitmq/amqp091-go"
    "github.com/google/uuid"

    "example.com/pz14-queue/pkg/amqpclient"
    "example.com/pz14-queue/pkg/jobs"
    "example.com/pz14-queue/pkg/queues"
)

func main() {
    rabbitURL := os.Getenv("RABBIT_URL")
    if rabbitURL == "" {
        rabbitURL = "amqp://guest:guest@localhost:5672/"
    }
    port := os.Getenv("PORT")
    if port == "" {
        port = "8082"
    }

    conn := amqpclient.MustConnect(rabbitURL)
    defer conn.Close()
    ch, err := conn.Channel()
    if err != nil {
        log.Fatal("Failed to open channel:", err)
    }
    defer ch.Close()

    // Объявляем очереди (чтобы они существовали)
    if err := queues.SetupQueues(ch); err != nil {
        log.Fatal("Failed to setup queues:", err)
    }

    // HTTP обработчик: постановка задачи
    mux := http.NewServeMux()
    mux.HandleFunc("/v1/jobs/process-task", func(w http.ResponseWriter, r *http.Request) {
        if r.Method != http.MethodPost {
            http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
            return
        }

        var req struct {
            TaskID string `json:"task_id"`
        }
        if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
            http.Error(w, "invalid request: task_id required", http.StatusBadRequest)
            return
        }

        job := jobs.TaskJob{
            Job:       "process_task",
            TaskID:    req.TaskID,
            Attempt:   1,
            MessageID: uuid.New().String(),
        }
        body, _ := json.Marshal(job)

        err = ch.PublishWithContext(
            context.Background(),
            "",                 // exchange
            queues.MainQueue,   // routing key
            false, false,
            amqp.Publishing{
                ContentType:  "application/json",
                DeliveryMode: amqp.Persistent,
                Body:         body,
            },
        )
        if err != nil {
            log.Printf("Failed to publish: %v", err)
            http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
            return
        }

        w.Header().Set("Content-Type", "application/json")
        w.WriteHeader(http.StatusAccepted)
        json.NewEncoder(w).Encode(map[string]string{
            "status":  "accepted",
            "task_id": req.TaskID,
        })
    })

    log.Printf("Tasks service started on :%s", port)
    if err := http.ListenAndServe(":"+port, mux); err != nil {
        log.Fatal(err)
    }
}
