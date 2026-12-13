# AGENTS.md

## Сборка и тесты

Go в системе не установлен — все команды выполняются в `nix-shell`:

```sh
nix-shell --run 'go build ./...'
nix-shell --run 'go test -race ./...'
```

`make test` внутри shell запускает `go test -race ./...`.

## Структура

| Путь | Назначение |
|---|---|
| `cmd/gateway` | CLI шлюза |
| `cmd/agent` | CLI-обёртка над SDK агента |
| `internal/gateway` | CONNECT-handler, agent-listener, yamux-сервер |
| `pkg/agent` | Экспортируемый SDK агента (gomobile-совместимый API) |

## Правила

- **Запрещён `bufio` на туннельных conn.** Заголовки (`токен`, `host:port`,
  `OK`/`ERR`) читаются побайтово до `\n`: `bufio.Reader` заберёт в буфер байты,
  идущие за `\n`, и они потеряются при передаче conn/стрима в `yamux`/`io.Copy`.
- **Один стрим = одна goroutine + копи-пара.** На каждый yamux-стрим агент
  поднимает одну goroutine, внутри — `io.Copy` в обе стороны; завершение любой
  стороны закрывает стрим и целевое соединение.
