# Proxy Bridge (Golang)

Проект состоит из двух сервисов:

1. `local-proxy` (HTTP proxy, порт `6767` по умолчанию)
2. `remote-proxy` (socket.io сервер, порт `8080` по умолчанию)

Логика:

- Приложение/браузер отправляет запрос в локальный прокси.
- Локальный прокси:
  - Для обычного HTTP отправляет JSON-пакет на удаленный прокси (`http_request`).
  - Для HTTPS (`CONNECT`) открывает TCP-туннель через события `open_tunnel` / `tunnel_data`.
- Удаленный прокси делает выход в интернет и отправляет ответ назад.

## Быстрый старт (локально)

Требования:

- Go 1.22+

```powershell
cd C:\Users\Olya1430\Downloads\proxy-bridge
go mod tidy
```

Терминал 1 (удаленный прокси):

```powershell
cd C:\Users\Olya1430\Downloads\proxy-bridge
$env:PROXY_SHARED_TOKEN="change-me-strong-token"
go run .\cmd\remote-proxy
```

Терминал 2 (локальный прокси):

```powershell
cd C:\Users\Olya1430\Downloads\proxy-bridge
$env:REMOTE_SOCKET_IO_URL="http://127.0.0.1:8080"
$env:LOCAL_PROXY_ADDR="127.0.0.1:6767"
$env:PROXY_SHARED_TOKEN="change-me-strong-token"
go run .\cmd\local-proxy
```

После старта `local-proxy`:

- Включается системный прокси в Windows (`HKCU\...\Internet Settings`).
- При завершении процесса (Ctrl+C) прокси автоматически отключается.

## Проверка

```powershell
curl.exe -x http://127.0.0.1:6767 http://example.com
curl.exe -x http://127.0.0.1:6767 https://example.com
```

## Переменные окружения

- `PROXY_SHARED_TOKEN` — общий обязательный токен авторизации (должен совпадать в обоих сервисах)
- `REMOTE_SOCKET_IO_URL` — URL удаленного сокет-сервера (по умолчанию `http://127.0.0.1:8080`).
  - Для удаленного хоста нужно использовать `https://`/`wss://`.
- `LOCAL_PROXY_ADDR` — адрес локального прокси (по умолчанию `127.0.0.1:6767`)
- `LOCAL_MAX_HTTP_BODY_BYTES` — лимит тела входящего HTTP-запроса для `local-proxy` (по умолчанию `2097152`)
- `LOCAL_MAX_TUNNEL_CHUNK_BYTES` — лимит чанка туннеля для `local-proxy` (по умолчанию `32768`)
- `REMOTE_LISTEN_ADDR` — адрес прослушивания `remote-proxy` (по умолчанию `:8080`)
- `REMOTE_TLS_CERT_FILE` / `REMOTE_TLS_KEY_FILE` — включают TLS на `remote-proxy`
- `REMOTE_MAX_HTTP_BODY_BYTES` — лимит тела запроса, принимаемого удаленным прокси (по умолчанию `2097152`)
- `REMOTE_MAX_TUNNEL_CHUNK_BYTES` — лимит чанка туннеля на удаленном прокси (по умолчанию `32768`)
- `REMOTE_MAX_HTTP_RPS` — rate limit входящих `http_request` на 1 socket-соединение (по умолчанию `50`)
- `REMOTE_ALLOWED_HOSTS` — allowlist хостов для HTTP и CONNECT (CSV, например: `example.com,api.example.com`). Если пусто — разрешены все.

### TLS-ready запуск удаленного прокси

```powershell
cd C:\Users\Olya1430\Downloads\proxy-bridge
$env:PROXY_SHARED_TOKEN="change-me-strong-token"
$env:REMOTE_LISTEN_ADDR=":443"
$env:REMOTE_TLS_CERT_FILE="C:\certs\fullchain.pem"
$env:REMOTE_TLS_KEY_FILE="C:\certs\privkey.pem"
$env:REMOTE_ALLOWED_HOSTS="example.com,api.example.com"
go run .\cmd\remote-proxy
```

Локальный прокси в этом случае:

```powershell
cd C:\Users\Olya1430\Downloads\proxy-bridge
$env:PROXY_SHARED_TOKEN="change-me-strong-token"
$env:REMOTE_SOCKET_IO_URL="https://your-domain.example"
go run .\cmd\local-proxy
```

## Где деплоить `remote-proxy`

Рекомендуемые варианты:

- [Render](https://render.com/) — самый простой старт (free/cheap), быстрый деплой из GitHub.
- [Railway](https://railway.app/) — тоже просто, удобные переменные окружения.
- [Fly.io](https://fly.io/) — хорош для низкой задержки и edge-регионов.
- VPS (`Hetzner`, `Timeweb Cloud`, `DigitalOcean`) — максимум контроля.

Минимальные требования для `remote-proxy`:

- 1 vCPU, 512MB RAM хватит для прототипа.
- Открытый порт `8080` (или через reverse proxy/Nginx).
- TLS (желательно) и файрволл на вход.

## Важно

- Это прототип для обучения/POC.
- Полезная нагрузка шифруется транспортом только при использовании TLS (`https`/`wss`).
- Для production стоит добавить:
  - метрики/логи;
  - retry/backoff;
  - шифрование payload (дополнительно к TLS).
