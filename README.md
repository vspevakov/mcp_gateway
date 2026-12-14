# Agent MCP Gateway

Шлюз даёт агенту одну точку входа в несколько MCP-серверов. Через `/mcp/` клиент ищет и вызывает инструменты в пределах прав пользователя. PostgreSQL хранит права доступа, пользовательские подключения и очередь операций, требующих подтверждения.

## Локальный запуск

Понадобятся Python 3.12 или 3.13, OpenSSL, Docker и curl. Выполните команды из корня репозитория в одном терминале Bash или Zsh. Пример поднимает временный PostgreSQL 17 и шлюз на адресе обратной петли.

**1. Установите зависимости и соберите каталог.** Если используете Python 3.12, замените `python3.13` на `python3.12`.

```sh
python3.13 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements.lock
export PYTHONPATH="$PWD/src"
python scripts/compile_catalog.py --catalog catalog --require-inventory --output config/mcp.yaml
```

В [демонстрационном манифесте](catalog/servers/demo.json) сервер выключен. Такой каталог позволяет проверить запуск и авторизацию без доступа к внешним системам.

**2. Запустите временную БД и примените миграции.** Контейнер хранит данные в памяти до остановки.

```sh
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
docker run --detach --rm --name agent-mcp-demo-db \
  --publish 127.0.0.1:55432:5432 --tmpfs /var/lib/postgresql/data \
  -e POSTGRES_USER=gateway -e POSTGRES_DB=gateway -e POSTGRES_PASSWORD postgres:17-alpine
export GATEWAY_DATABASE_URL="postgresql://gateway:${POSTGRES_PASSWORD}@127.0.0.1:55432/gateway"
until docker exec agent-mcp-demo-db pg_isready -q -h 127.0.0.1 -U gateway -d gateway; do sleep 1; done
python -m mcp_gateway.migrate
```

**3. Создайте ключи для локального клиента и запустите шлюз.** Клиент подписывает запрос закрытым ключом. Шлюзу нужен его открытый ключ.

```sh
export DEMO_KEY_DIR="$(mktemp -d)"
openssl genrsa -out "$DEMO_KEY_DIR/private.pem" 2048
openssl rsa -in "$DEMO_KEY_DIR/private.pem" -pubout -out "$DEMO_KEY_DIR/public.pem"
export GATEWAY_CORE_PUBLIC_KEY_FILE="$DEMO_KEY_DIR/public.pem"
python -m uvicorn mcp_gateway.api:create_app --factory --host 127.0.0.1 --port 8000 &
GATEWAY_PID=$!
curl --retry 8 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:8000/readyz
```

При доступной БД `/readyz` вернёт `{"status":"ready"}`. В ответе `/healthz` поле `servers` показывает число включённых MCP-серверов.

**4. Проверьте подписанный запрос.** Пример выпускает токен на одну минуту и выводит список доступных серверов. С исходным каталогом результат будет `{"items":[]}`.

```sh
python - <<'PY'
import os
import time
from pathlib import Path
from uuid import uuid4

import httpx
import jwt

now = int(time.time())
claims = {
    "iss": "agent-core", "aud": "mcp-gateway", "sub": "demo-user",
    "iat": now, "nbf": now, "exp": now + 60, "jti": str(uuid4()),
    "contract": "core-gateway-v1", "selection": {},
}
key = (Path(os.environ["DEMO_KEY_DIR"]) / "private.pem").read_bytes()
token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": "core-v1"})
response = httpx.get("http://127.0.0.1:8000/internal/servers",
                     headers={"Authorization": f"Bearer {token}"})
response.raise_for_status()
print(response.text)
PY
```

Чтобы завершить проверку, выполните `kill "$GATEWAY_PID"` и `docker stop agent-mcp-demo-db`. Созданные ключи находятся во временном каталоге `$DEMO_KEY_DIR`.

## Как подключить свой MCP-сервер

1. Создайте `catalog/servers/<id>.json` по образцу демонстрационного манифеста. Задайте совпадающий с именем файла `id`, адрес своего MCP endpoint по HTTPS, отдельное имя `auth_profile` и `enabled: true`. Профиль `mode: none` подходит для сервера, которому не нужны учётные данные.
2. Запишите проверенный список инструментов в `catalog/inventory/<id>.json`. Для сервера с одним инструментом чтения пример содержимого — `{"tools":[{"name":"lookup","effect":"read"}]}`. Для доверенного сервера с корректными аннотациями установите `trust_read_only_annotations: true`. Инструмент чтения должен объявлять `readOnlyHint: true`. Операции записи перечислите в `write_tools` для блокировки или настройте их подтверждение по правилам из SECURITY.md.
3. Пересоберите каталог командой из первого шага локального запуска и перезапустите шлюз. Выдайте пользователю доступ запросом `PUT /internal/admin/servers/<id>/access/<user_id>` с административным JWT. Проверьте результат через `GET /internal/servers` с JWT этого пользователя.

Каталог можно вести прямо в этом репозитории. Для команд, использующих GitLab, у шлюза есть дополнительный API заявок на изменение каталога. Он требует отдельной настройки GitLab.

## Подготовка операций и статус подключения

Если для операции задано `approval_prepare`, клиент передаёт в `invoke_tool` аргументы по `inputSchema` из `search_tools`. Шлюз вызывает внутренний инструмент чтения, проверяет подготовленные аргументы по схеме записи и сохраняет их в карточке. После подтверждения шлюз повторно проверяет схему записи и выполняет сохранённую операцию. Если подготовка недоступна, поиск и карточка сервера возвращают `invocable: false` и `blocked_reason: approval_preparation_unavailable`.

Передавайте `schema_hash` из поиска без пересчёта. Начиная с 0.1.1 для операций с `approval_prepare` он учитывает обе входные схемы. При ошибке `tool_schema_changed_search_again` повторите поиск. Ранее созданные карточки сохраняют силу до истечения их срока при неизменных правах, подключении и схеме записи.

В ответе `GET /internal/connections` сначала проверяйте `unavailable`. Значение `true` означает, что шлюз не смог проверить подключение. Покажите пользователю ошибку проверки и предложите повторить запрос позже. Если этого признака нет, `connected: false` означает отсутствие подключения.

## Тесты

Для полного набора тестов нужен отдельный экземпляр PostgreSQL. Следующие команды собирают тестовый образ, запускают проверки с временной БД и освобождают ресурсы.

```sh
docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from tests
docker compose -f compose.test.yaml down
```

Рабочий образ собирается командой `docker build -t agent-mcp-gateway .`. При развёртывании передайте процессу адрес PostgreSQL, смонтируйте собранный каталог и открытый ключ, задайте `GATEWAY_CONFIG_FILE` и `GATEWAY_CORE_PUBLIC_KEY_FILE` путями внутри контейнера. Выполните `python -m mcp_gateway.migrate` из того же образа перед запуском HTTP-сервиса. Требования к доступу и хранению ключей описаны в [SECURITY.md](SECURITY.md).
