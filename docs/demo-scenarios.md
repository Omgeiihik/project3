# Демонстрация лабораторной работы №4

## Запуск

```powershell
Copy-Item .env.example .env
# При необходимости измените пароль RabbitMQ в .env
docker compose up --build
```

После запуска откройте `http://127.0.0.1:8000/`: на главной странице есть
интерактивная демонстрация. Создайте заказ, начните перевозку, подтвердите доставку
и выберите успешную или отклонённую оплату. Клиент использует только API Gateway:
`http://127.0.0.1:8000`.
Swagger UI gateway: `http://127.0.0.1:8000/docs`. Остановка — `Ctrl+C`.
Базы сервисов создаются отдельно в `data/`. Для другого набора портов или
каталога данных задайте `FREIGHT_PORT_BASE` и `FREIGHT_DATA_DIR`; таймаут
межсервисных HTTP-вызовов настраивается через `FREIGHT_HTTP_TIMEOUT` (секунды,
по умолчанию 10).

## Сквозной сценарий: успешная доставка и оплата

Каждую клиентскую команду отправляйте на gateway, а не на порт отдельного сервиса.
Сохраните ответ создания как `$order`; для каждого нового заказа используйте
новый `Idempotency-Key`.

```powershell
$base = "http://127.0.0.1:8000"
$key = [guid]::NewGuid().ToString()
$body = @{
  clientId = [guid]::NewGuid().ToString()
  pickupAddress = "Москва, ул. Ленина, 1"
  deliveryAddress = "Санкт-Петербург, Невский пр., 10"
  cargo = @{ weightKg = 1500; volumeM3 = 10; type = "GENERAL" }
} | ConvertTo-Json -Depth 5

$order = Invoke-RestMethod -Method Post -Uri "$base/api/v1/orders" `
  -Headers @{ "Idempotency-Key" = $key } `
  -ContentType "application/json" -Body $body
$order | ConvertTo-Json -Depth 8
```

Создание синхронно проходит `order-service → routing-service → dispatch-service →
document-service`. Ответ включает рассчитанную цену, назначенные ресурсы и два
документа. События `order.status.changed` параллельно поступают в tracking и
notification.

Далее водитель начинает перевозку, передаёт координаты и подтверждает доставку:

```powershell
Invoke-RestMethod -Method Post -Uri "$base/api/v1/tracking/$($order.id)/start" `
  -ContentType "application/json" -Body "{}"
$point = @{
  orderId = $order.id; latitude = 55.75; longitude = 37.61
  timestamp = [DateTime]::UtcNow.ToString("o")
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$base/api/v1/tracking/location" `
  -ContentType "application/json" -Body $point
Invoke-RestMethod -Method Post -Uri "$base/api/v1/tracking/$($order.id)/complete" `
  -ContentType "application/json" -Body "{}"
```

`tracking-service` публикует `delivery.completed`. `settlement-service` получает
событие, создаёт счёт и публикует `invoice.created`; `order-service` сохраняет
`invoiceId` и переводит заказ в `INVOICED`, а `dispatch-service` освобождает
транспорт. Эти шаги асинхронны, поэтому опрашивайте
заказ через gateway, пока поле `invoiceId` не заполнено:

```powershell
do {
  Start-Sleep -Milliseconds 100
  $order = Invoke-RestMethod -Uri "$base/api/v1/orders/$($order.id)"
} while (-not $order.invoiceId)
```

Завершите оплату. Вызов принимает платёжный webhook и требует отдельный ключ
идемпотентности; повтор с тем же ключом и телом возвращает прежний результат.

```powershell
$payment = @{
  invoiceId = $order.invoiceId; status = "SUCCESS"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$base/api/v1/payments/webhook" `
  -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } `
  -ContentType "application/json" -Body $payment
```

Событие `payment.received` переводит заказ через `PAID` в `CLOSED`. Итог проверяется
через `GET /api/v1/orders/{id}`. PDF можно получить через
`GET /api/v1/documents/{documentId}`, точки — через `GET /api/v1/tracking/{orderId}`.

## Сбой: платёж отклонён и компенсация

Создайте и доставьте второй заказ теми же командами, затем дождитесь его `invoiceId`.
Отправьте callback со статусом `FAILED`:

```powershell
$payment = @{
  invoiceId = $order.invoiceId; status = "FAILED"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$base/api/v1/payments/webhook" `
  -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } `
  -ContentType "application/json" -Body $payment
```

Платёжный адаптер меняет статус выставленного счёта на `CANCELLED` и публикует
`payment.failed`. Оркестратор устанавливает заказу `PAYMENT_FAILED`, notification
сохраняет уведомление клиенту. Перевозку не откатываем: товар уже доставлен;
компенсация выполняется финансово — отменой неоплаченного счёта и уведомлением.

При ошибке синхронного шага оформления сага переводит заказ в `CANCELLED`,
освобождает назначенный транспорт и удаляет уже созданные документы. Эти действия
идемпотентны; ошибка самой компенсации возвращается явно в Problem Details.
Освобождение транспорта выполняется даже если ответ `dispatch-service` не был
получен (например, таймаут): endpoint удаления назначения идемпотентен.
Если компенсация всё же не удалась, заказ попадает в `pending_compensations`, и
фоновый worker повторяет освобождение транспорта и очистку документов, пока
сервисы не восстановятся; клиенту не нужно повторять запрос.

Повтор `POST /api/v1/orders` с тем же `Idempotency-Key` после успешного завершения
саги возвращает исходный заказ в его текущем статусе, а не `409`. Если сага уже
скомпенсирована (`CANCELLED`), повтор возвращает `503`, заново пытается выполнить
компенсацию и требует новый ключ. Если сага была прервана падением процесса
(`NEW`, `ROUTE_CALCULATED` или `ASSIGNED` без двух документов), тот же повтор
продолжает её с сохранённого шага.

## Надёжность асинхронных событий

`order.status.changed`, `payment.received`, `payment.failed`, `delivery.completed`
и `invoice.created` сохраняются в `event_outbox` атомарно с изменением состояния
и публикуются фоновым процессом в durable RabbitMQ queues. Публикатор помечает
событие отправленным после publisher confirm; потребители подтверждают сообщение
после обработки. При ошибке обработчика сообщение возвращается в очередь.
Повтор платёжного callback или `complete` может опубликовать прежний `eventId`;
обработчики безопасно пропускают дубликаты через `processed_events`.

### Сбой: оплата успешна, но статус заказа временно не обновляется

Интеграционный тест имитирует сбой обработчика `payment.received` три раза:
settlement-service уже сохраняет успешную оплату (`PAID`), но заказ пока остаётся
`INVOICED`. Событие остаётся неопубликованным в outbox. После восстановления
обработчика фоновый outbox-публикатор отправляет событие повторно, и заказ
переходит в `CLOSED`. Это проверка восстановления, а не возврат средств:
платёж уже прошёл, повторного списания нет.

Запустить сценарий из корня проекта в PowerShell:

```powershell
.\.venv\Scripts\python.exe -m unittest -v `
  tests.test_workflow.FreightWorkflowTests.test_paid_order_status_recovers_after_temporary_handler_failure
```

Этот workflow-тест использует in-memory broker для моделирования временного
сбоя обработчика. Проверка сохранения сообщения в настоящей RabbitMQ-очереди
выполняется отдельно в `tests.test_rabbitmq`.

## Границы реальных компонентов и моков

| Компонент / связь | Реализация |
|---|---|
| Gateway, order, routing, dispatch, documents, tracking, settlement, notifications | Отдельные FastAPI-приложения и HTTP-порты; запускаются локально одним процессом |
| Межсервисные синхронные вызовы | Реальные HTTP/JSON-запросы между локальными портами; клиентский трафик проходит через gateway |
| Хранилище каждого сервиса | Отдельный постоянный SQLite-файл |
| Асинхронные события | RabbitMQ topic exchange `freight.events`, durable очередь на каждого подписчика, persistent messages и manual ACK |
| Картографический провайдер | Детерминированный мок расчёта дистанции и стоимости в routing-service |
| Платёжный шлюз | Мок: `POST /api/v1/payments/webhook`, статус задаётся `SUCCESS` или `FAILED` |
| PDF/MinIO и Keycloak | MinIO заменён локально сгенерированным PDF; Keycloak/JWT не поднимается, внутренние порты закрыты dev-токеном |

Проверка:

```powershell
python -m unittest -v tests.test_units
python -m unittest -v tests.test_workflow
```

`tests.test_workflow` использует in-memory fake broker, чтобы изолированно проверять
бизнес-сценарии. Для проверки реальной durable очереди сначала запустите RabbitMQ
через Compose, задайте `RABBITMQ_HOST=localhost` и credentials из `.env`, затем
выполните `python -m unittest -v tests.test_rabbitmq`.
