# CI/CD для лабораторной работы №5

## Платформа и охват

Используется GitHub Actions: код проекта находится на GitHub, поэтому workflow
запускается на GitHub-hosted runner без отдельного CI-сервера. Файл конфигурации:
`.github/workflows/ci-cd.yml`.

Лабораторная №4 запускает семь бизнес-сервисов и API Gateway как одно локальное
демо-приложение с отдельными HTTP-портами и SQLite-файлами. Pipeline проверяет
всю систему и публикует один образ `freight-system`; RabbitMQ запускается отдельным
контейнером. В тестовом job GitHub Actions также поднимает RabbitMQ service и
проверяет durable очередь и повторную доставку после перезапуска consumer.
Разделение приложений на отдельные сервисные образы в этом демо пока не настроено.

## Этапы workflow

Workflow запускается автоматически при Pull Request в `main`, при push в `main`
и вручную через **Actions → CI/CD → Run workflow**. Пайплайн разделён на три
последовательных job-а: `build → test → package`.

1. **Build microservices**: устанавливает Python 3.12 и зависимости (pip cache
   включён), компилирует все Python-модули (`compileall`) и импортирует каждый
   из восьми модулей сервисов (gateway + семь бизнес-сервисов). Это проверяет
   сборку каждого сервиса независимо.
2. **Unit and integration tests**: запускает unit-тесты
   (`tests.test_units`: события, идемпотентность, брокер, состояния заказа,
   тарификация, PDF), интеграционные тесты (`tests.test_workflow`: сквозной
   заказ, доставка, оплата, компенсация саги и API Gateway с fake broker) и
   `tests.test_rabbitmq` против RabbitMQ service.
3. **Build container and publish on main**: выполняется только после успешных
   тестов. Docker Buildx собирает `Dockerfile`; GitHub Actions cache используется
   для слоёв образа. При Pull Request образ собирается, но не публикуется.
   CD-часть этого же job выполняется только при успешном push в `main` и публикует
   образ в GitHub Container Registry как `ghcr.io/<owner>/<repo>:main` и
   `:sha-<commit>`. Имя репозитория приводится к нижнему регистру в отдельном
   шаге, так как этого требует Docker.

Публикация авторизуется временным `${{ secrets.GITHUB_TOKEN }}` и правом
`packages: write` только у job публикации. Персональные токены и пароли не нужны
и в репозитории не хранятся. Публичность пакета настраивается в GitHub Packages;
первую публикацию при необходимости следует сделать видимой вручную.

## Проверка локально

PowerShell:

```powershell
Copy-Item .env.example .env
# При необходимости измените пароль RabbitMQ в .env
docker compose up --build
```

Для запуска тестов на хосте поднимите только RabbitMQ:

```powershell
docker compose up -d rabbitmq
$env:RABBITMQ_HOST = "localhost"
$env:RABBITMQ_PORT = "5672"
$env:RABBITMQ_USER = "freight"
$env:RABBITMQ_PASSWORD = "change-this-local-password"
python -m pip install -r requirements.txt
python -m compileall -q services tests
python -m unittest -v tests.test_units
python -m unittest -v tests.test_workflow
python -m unittest -v tests.test_rabbitmq
```

Откройте `http://localhost:8000/` для демо или `http://localhost:8000/docs`
для Swagger. Docker Desktop должен быть запущен. Для остановки контейнеров без
удаления данных используйте `docker compose down`; `docker compose down -v`
удалит также volumes `freight-data` и `rabbitmq-data`. Проверить состояние контейнера:

```powershell
docker ps
docker inspect --format='{{.State.Health.Status}}' <container-id>
```

## Демонстрация workflow

### Успешный запуск

1. Откройте страницу workflow проекта:
   [Actions → CI/CD](https://github.com/Omgeiihik/project3/actions/workflows/ci-cd.yml).
   Для запуска нужны права на просмотр репозитория.
2. Если в списке уже есть успешный запуск, откройте его. Если запусков нет,
   нажмите **Run workflow**, выберите ветку `main` и нажмите **Run workflow**
   ещё раз. Это ручной CI-прогон; он не требует изменения кода.
3. Дождитесь завершения и раскройте задания по очереди:
   - **Build microservices** — покажите шаги компиляции и импорта модулей.
   - **Unit and integration tests** — раскройте `Run unit tests`,
     `Run integration tests` и `Verify durable RabbitMQ queues`. В логах видны
     результаты тестов, а RabbitMQ запускается отдельным сервисом этого job.
   - **Build container and publish on main** — покажите успешную сборку Docker
     образа.
4. Для показа конкретного лога откройте job, затем нужный шаг. Архив логов
   запуска можно скачать через меню `...` на странице запуска (**Download log
   archive**). Для отчёта сохраните ссылку на запуск или скриншоты итогов и
   раскрытых тестовых шагов.

### Что запускает публикацию образа

- Ручной запуск и Pull Request проверяют код и собирают образ, но не публикуют
  его в GHCR.
- После успешного push в `main` job сборки публикует образ
  `ghcr.io/omgeiihik/project3` с тегами `main` и `sha-<commit>`.
- Поэтому для демонстрации именно публикации нужен успешный push или merge
  Pull Request в `main`; для обычного показа CI достаточно ручного запуска.

### Неуспешный тест (необязательно)

Чтобы показать, что pipeline останавливается при ошибке, создайте отдельную
временную ветку, внесите заведомо неверное ожидание в один из тестов и откройте
Pull Request в `main`. Job **Unit and integration tests** завершится ошибкой,
а зависящий от него job сборки/публикации не выполнится. Такой Pull Request
нельзя сливать: закройте его после показа.

Локальный запуск Docker и тестов не создаёт запись в GitHub Actions. Скриншоты
настоящих прогонов можно добавить в этот документ после их выполнения в GitHub.

## Ссылки

- [Workflow CI/CD](../.github/workflows/ci-cd.yml)
- [Dockerfile](../Dockerfile)
- [Unit-тесты](../tests/test_units.py)
- [Интеграционные тесты ЛР4](../tests/test_workflow.py)
- [GitHub Actions проекта](https://github.com/Omgeiihik/project3/actions/workflows/ci-cd.yml)
