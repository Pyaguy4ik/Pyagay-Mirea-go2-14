package jobs

type TaskJob struct {
    Job       string `json:"job"`        // "process_task"
    TaskID    string `json:"task_id"`
    Attempt   int    `json:"attempt"`    // номер попытки
    MessageID string `json:"message_id"` // уникальный ID сообщения
}
