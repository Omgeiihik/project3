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

1. Запушьте изменения в `main` или откройте Pull Request в `main`.
2. Откройте вкладку **Actions → CI/CD** и сохраните скриншоты успешных этапов
   и логи тестов. В pull request выполняется сборка образа, но публикация
   пропускается; после merge в `main` образ публикуется в GHCR.
3. Чтобы показать обработку ошибки, создайте временную ветку и измените ожидание
   в одном из тестов на заведомо неверное. Workflow должен завершиться ошибкой
   в job `Unit and integration tests`; зависимый job сборки и публикации
   не запустится. Не сливайте такой PR. После восстановления теста откройте PR
   снова и покажите успешный прогон.

Скриншоты настоящих прогонов добавляются сюда после запуска workflow в GitHub;
локальная сборка не является подтверждением выполнения GitHub Actions.

## Ссылки

- [Workflow CI/CD](../.github/workflows/ci-cd.yml)
- [Dockerfile](../Dockerfile)
- [Unit-тесты](../tests/test_units.py)
- [Интеграционные тесты ЛР4](../tests/test_workflow.py)
- [GitHub Actions проекта](https://github.com/Omgeiihik/project3/actions/workflows/ci-cd.yml)
