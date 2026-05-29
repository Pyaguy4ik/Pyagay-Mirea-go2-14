# Практическое занятие №14: Очередь задач (producer–consumer). Retries, DLQ, идемпотентность

## Описание

Реализована очередь задач по модели **producer–consumer** с использованием RabbitMQ.  
- **Producer** – HTTP‑сервис `tasks`, который принимает запросы на обработку задачи и публикует сообщение в основную очередь `task_jobs`.  
- **Consumer** – отдельный worker, который читает задачи, имитирует обработку и реализует:  
  - ограниченное число повторных попыток (retries)  
  - пересылку сообщения в **DLQ (Dead Letter Queue)** после исчерпания попыток  
  - идемпотентность (проверка по `message_id`)

---

## Технологии

- **Go** 1.21+  
- **RabbitMQ** (брокер сообщений)  
- **Docker Compose** (запуск RabbitMQ)  
- **amqp091-go** – клиент для RabbitMQ

---

## Структура проекта

![Структура проекта](screen/structure.png)

### Запустить worker (consumer)
![Структура проекта](screen/worker_started.png)

### Запустить сервис tasks (producer)
![Структура проекта](screen/tasks_started.png)

## Демонстрация работы
### 1. Успешная задача (task_id = t_001)
![Структура проекта](screen/success.png)

### 2. Задача с ошибкой (task_id = t_fail)
![Структура проекта](screen/error.png)

### 3. Проверка очередей через RabbitMQ Management UI
![Структура проекта](screen/rabbit.png)
![Структура проекта](screen/messages.png)

### 4. Логи
![Структура проекта](screen/worker_logs.png)
