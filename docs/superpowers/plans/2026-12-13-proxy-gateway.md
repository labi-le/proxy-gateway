# Proxy Gateway Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Обратный L4 прокси: HTTP CONNECT на шлюзе → yamux-стрим к агенту → TCP до целевого хоста, плюс gomobile-совместимый SDK агента.

**Architecture:** Один Go-модуль. Шлюз (`internal/gateway`) слушает CONNECT :8080 и агент-порт :9090, поверх агент-соединения — `yamux.Server`. Агент (`pkg/agent`) — `yamux.Client` с семафором конкурентности. Общие примитивы (строковый фрейминг, двунаправленное копирование с idle-watchdog) — в `internal/relay`.

**Tech Stack:** Go 1.23+, `hashicorp/yamux`, stdlib `net/http` (hijack), `gomobile` (только цель `aar`).

**Spec:** `docs/superpowers/specs/2026-12-13-proxy-gateway-design.md`

## Global Constraints

- Модуль: `github.com/labile/proxy-gateway`, Go ≥ 1.23.
- Все команды — внутри `nix-shell` (`nix-shell --run '...'`); Go в системе нет.
- Публичный API `pkg/agent`: только `string`/`error` в сигнатурах (gomobile bind); никаких `context.Context`, каналов, `uint`, `time.Duration`.
- Строковый фрейминг — побайтовое чтение до `\n` через `relay.ReadLine`; `bufio` на conn/стримах запрещён (теряются байты за разделителем).
- Таймауты из спеки §5: dial до цели 10s, dial до шлюза в `Start` 10s, handshake на шлюзе 15s, handshake на агенте 10s, токен 10s, idle 90s общий watchdog. Каждый handshake-deadline снимается `SetDeadline(time.Time{})` сразу после обмена заголовками (иначе туннель умрёт через 10s — быстрый E2E это не ловит).
- Лимит стримов агента: 256 по умолчанию; переполнение → `ERR limit`.
- Проверка всего: `go test -race ./...` зелёный.
- Git-коммиты: только по явной просьбе пользователя (AGENTS.md); шаги «Commit» в плане выполняются только после такой просьбы.

## Review Focus

1. **CONNECT без порта** (`curl -x ... http://host` → `CONNECT host:80`, но ручной `CONNECT example.com HTTP/1.1`) — шлюз обязан дописать `:443`, иначе агент получит недиалабельный адрес. → тест в Task 4.
2. **Не-CONNECT метод** на :8080 (`GET /`) — `405`, без hijack и без открытия стрима. → тест в Task 4.
3. **Half-close**: клиент закрыл запись (FIN), но читает — целевой хост должен увидеть EOF, ответ дойдёт. `relay.Proxy` обязан делать `CloseWrite`, а не грубое `Close`. → тест в Task 2.
4. **Односторонний поток**: сервер качает, клиент молчит > 90s — соединение НЕ должно рваться (idle = нет данных в обоих направлениях). → тест в Task 2.
5. **Reconnect агента**: второй агент с тем же токеном заменяет сессию; старая сессия закрыта, CONNECT идёт через новую. → тест в Task 5.
6. **Deadline не снят**: туннель с постоянным трафиком живёт дольше handshake-таймаута (15s). Быстрый E2E этого не ловит. → тест в Task 5.

---

### Task 1: Скелет репозитория

**Files:**
- Create: `shell.nix`, `go.mod`, `Makefile`, `AGENTS.md`, `.gitignore` (уже есть — дополнить)

**Interfaces:**
- Produces: рабочий nix-shell с `go` и `gomobile`; модуль `github.com/labile/proxy-gateway` с зависимостью `github.com/hashicorp/yamux`.

- [ ] **Step 1: shell.nix**

```nix
{ pkgs ? import <nixpkgs> {} }:
pkgs.mkShell { buildInputs = [ pkgs.go pkgs.gomobile ]; }
```

- [ ] **Step 2: Инициализировать модуль и зависимость**

Run: `nix-shell --run 'go mod init github.com/labile/proxy-gateway && go get github.com/hashicorp/yamux@latest'`
Expected: `go.mod`/`go.sum` созданы, без ошибок сети.

- [ ] **Step 3: Makefile**

Цели: `test` → `go test -race ./...`; `run-gateway` → `go run ./cmd/gateway`; `run-agent` → `go run ./cmd/agent`; `aar` → `gomobile bind -target=android -o agent.aar ./pkg/agent`. Комментарий у `aar`: требует локальный Android SDK/NDK.

- [ ] **Step 4: AGENTS.md**

Коротко: команды сборки/теста через `nix-shell --run`, структура каталогов, запрет `bufio` на туннельных conn, гайдлайн «один стрим = одна goroutine + копи-пара». `.gitignore`: добавить `agent.aar`, `*.test`.

- [ ] **Step 5: Проверка**

Run: `nix-shell --run 'go build ./...'`
Expected: успех (пустой модуль собирается).

### Task 2: `internal/relay` — фрейминг и прокси-копирование

**Files:**
- Create: `internal/relay/relay.go`, `internal/relay/relay_test.go`

**Interfaces:**
- Produces:
  - `func ReadLine(r io.Reader, maxLen int) (string, error)` — побайтово до `\n`, режет `\r\n`; `maxLen` (4096) превышен → ошибка.
  - `func WriteLine(w io.Writer, s string) error` — пишет `s + "\n"`.
  - `const StatusOK = "OK"`, префикс ошибок `"ERR "`.
  - `func Proxy(a, b net.Conn, idle time.Duration)` — блокирует, пока обе стороны не закроются или не сработает idle; закрывает оба conn при выходе.

- [ ] **Step 1: Падающие тесты**

`relay_test.go` (пакет `relay`):
- `TestReadLine`: `ReadLine(strings.NewReader("host:443\r\nrest"), 4096)` → `"host:443"`, и остаток `rest` читается из того же reader (доказывает отсутствие буферизации).
- `TestReadLineTooLong`: поток из `maxLen+1` байт без `\n` → ошибка.
- `TestProxyHalfClose`: **реальные TCP loopback-соединения** (`net.Listen`/`net.Dial`, две пары; `net.Pipe` не поддерживает half-close — не использовать). Одна сторона `CloseWrite` → встречная получает `io.EOF`, при этом обратное направление ещё передаёт данные до закрытия. Читающие стороны дренить в горутинах, иначе запись встанет.
- `TestProxyIdleTimeout`: TCP-пара, обе стороны молчат, `idle=100ms` → `Proxy` возвращается ≤ 2s, оба conn закрыты.
- `TestProxyOneWayTrafficKeepsAlive`: TCP-пара; `b` шлёт данные каждые 50ms, `a` молчит, `idle=150ms` → через 500ms `Proxy` ещё жив; принимающая сторона обязана дренить данные.

- [ ] **Step 2: Проверить падение**

Run: `nix-shell --run 'go test ./internal/relay/'`
Expected: FAIL (пакета нет).

- [ ] **Step 3: Реализация `relay.go`**

`ReadLine`: цикл `Read` одного байта до `\n`. `Proxy`: два `io.Copy` в goroutine'ах; обёртка-reader обновляет `atomic.Int64 lastActivity` на каждом успешном `Read`; watchdog-горутина (тикер `idle/2`) закрывает оба conn при простое > `idle`. По EOF одного направления: `CloseWrite` на встречном conn, если он реализует `interface{ CloseWrite() error }`, иначе полный `Close`; `Proxy` возвращается, когда оба направления завершены; `defer` закрывает оба conn и гасит watchdog.

- [ ] **Step 4: Проверка**

Run: `nix-shell --run 'go test -race ./internal/relay/'`
Expected: PASS, все 5 тестов.

### Task 3: `pkg/agent` — SDK агента

**Files:**
- Create: `pkg/agent/agent.go`, `pkg/agent/agent_test.go`

**Interfaces:**
- Consumes: `relay.ReadLine`, `relay.WriteLine`, `relay.StatusOK`, `relay.Proxy` (Task 2).
- Produces:
  - `func New() *Agent` (лимит 256, dial-timeout 10s, handshake 10s, idle 90s).
  - `func (a *Agent) Start(token, endpoint string) error` — асинхронный: диалит, пишет токен, поднимает `yamux.Client`, запускает фоновый accept-цикл, возвращает `nil`.
  - `func (a *Agent) Stop()` — идемпотентный; закрывает сессию, ждёт стрим-горутины.
  - Неэкспортируемое поле `maxStreams int` (тесты в том же пакете переопределяют).

- [ ] **Step 1: Падающие тесты (фейк-шлюз в тесте)**

Хелпер `fakeGateway(t)`: TCP-listener; на accept — `relay.ReadLine` токена, `yamux.Server(conn)`, возвращает `*yamux.Session`.
- `TestAgentProxiesToTarget`: `net.Listen` эхо-сервер как цель; `agent.Start("tok", addr)`; через сессию фейк-шлюза `OpenStream`, `WriteLine("127.0.0.1:echoPort")`, ждём `OK`, шлём байты → эхо возвращает их же. `Stop()` в конце.
- `TestAgentStreamLimit`: `a.maxStreams = 1`; медленный целевой listener, держащий соединение открытым (accept + блокировка на канале теста); первый стрим → `OK`, второй → `ERR limit`; разблокировать, `Stop()`.
- `TestAgentBadTarget`: стрим на несуществующий порт → `ERR ...`, стрим закрывается.
- `TestAgentStopIdempotent`: двойной `Stop()` не паникует; после `Stop()` `OpenStream` со стороны шлюза фейлится.

- [ ] **Step 2: Проверить падение**

Run: `nix-shell --run 'go test ./pkg/agent/'`
Expected: FAIL (пакета нет).

- [ ] **Step 3: Реализация `agent.go`**

`Agent{maxStreams:256, wg sync.WaitGroup, session *yamux.Session, done chan struct{}, once sync.Once}`. Поле `sem chan struct{}` **создаётся в `Start()`** по текущему значению `maxStreams` (`make(chan struct{}, a.maxStreams)`) — тесты в том же пакете ставят `a.maxStreams = 1` после `New()`, до `Start()`, и семафор обязан это подхватить. `Start`: `net.DialTimeout("tcp", endpoint, 10s)` → `SetDeadline(10s)` → `WriteLine(token)` → `SetDeadline(time.Time{})` → `yamux.Client` → goroutine `acceptLoop`: `AcceptStream` → `wg.Add` + goroutine `handleStream`. `handleStream`: `SetDeadline(now+10s)` на handshake; `ReadLine`; `select sem <- struct{}{}` иначе `WriteLine("ERR limit")` + close; `net.DialTimeout(target, 10s)` → ошибка → `WriteLine("ERR "+err)` + close; `WriteLine(StatusOK)` → **`SetDeadline(time.Time{})` до проксирования** → `relay.Proxy(stream, target, 90s)`; `defer`: `<-sem`, закрыть оба, `wg.Done`. `Stop`: `once.Do`: закрыть `done`, `session.Close()`, `wg.Wait()`.

- [ ] **Step 4: Проверка**

Run: `nix-shell --run 'go test -race ./pkg/agent/'`
Expected: PASS, все 4 теста.

### Task 4: `internal/gateway` — CONNECT-handler и agent-listener

**Files:**
- Create: `internal/gateway/gateway.go`, `internal/gateway/gateway_test.go`

**Interfaces:**
- Consumes: `relay.*` (Task 2).
- Produces:
  - `type Server struct { ConnectAddr, AgentAddr, Token string }`
  - `func (s *Server) ListenAndServe(ctx context.Context) error` — слушает оба порта, блокирует до `ctx.Done()`/ошибки, закрывает всё при выходе. (internal — `context` допустим.)

- [ ] **Step 1: Падающие тесты**

Хелпер: `Server` на случайных портах (`:0` недоступен через поля-строки → тест слушает `127.0.0.1:0` заранее и передаёт готовые адреса; либо `Server` экспортирует фактические адреса — выбрать: тест сам резервирует порты через `net.Listen`, закрывает, передаёт адреса).
- `TestConnectNoAgent`: `CONNECT example.com:443` без агента → `503`.
- `TestConnectNotConnectMethod`: `GET /` → `405`.
- `TestConnectDefaultPort`: с фейк-агентом (TCP + токен + `yamux.Client`, на стрим отвечает `OK` и записывает полученный заголовок в канал теста); `CONNECT example.com` (без порта) → фейк-агент получил `example.com:443`, клиент получил `200`.
- `TestConnectAgentError`: фейк-агент отвечает `ERR refused` → клиенту `502`.
- `TestConnectTokenRejected`: фейк-агент с неверным токеном → соединение закрыто шлюзом, `CONNECT` → `503`.

- [ ] **Step 2: Проверить падение**

Run: `nix-shell --run 'go test ./internal/gateway/'`
Expected: FAIL (пакета нет).

- [ ] **Step 3: Реализация `gateway.go`**

`ListenAndServe`: два listener'а; HTTP-сервер с handler'ом: не-CONNECT → `405`; `host := r.Host`, `net.SplitHostPort` ошибка → `host += ":443"`; `session := s.session.Load()` (atomic.Pointer[yamux.Session]), nil → `503`; `OpenStream` → ошибка → `503`; `SetDeadline(now+15s)` (15s > 10s dial-таймаута агента, чтобы `ERR` с медленного dial успел дойти), `WriteLine(host)`, `ReadLine` статуса: не `OK` → `502`; **`SetDeadline(time.Time{})`**; hijack → `200 Connection Established\r\n\r\n` → `relay.Proxy(clientConn, stream, 90s)`. Agent-listener: accept → `SetDeadline(10s)` → `ReadLine` ≠ token → close; `SetDeadline(time.Time{})`; `yamux.Server`; старую сессию `Close()`; `Store`. По `ctx.Done()`: `httpSrv.Shutdown`, закрыть listener'ы и сессию.

- [ ] **Step 4: Проверка**

Run: `nix-shell --run 'go test -race ./internal/gateway/'`
Expected: PASS, все 5 тестов.

### Task 5: E2E интеграция + reconnect

**Files:**
- Create: `integration_test.go` (корень, пакет `proxygateway_test`) — или `internal/integration/`. Выбор: корневой `integration_test.go`.

**Interfaces:**
- Consumes: `gateway.Server` (Task 4), `agent.New/Start/Stop` (Task 3), `httptest.NewTLSServer`.

- [ ] **Step 1: Падающий E2E-тест**

`TestEndToEndHTTPS`: `httptest.NewTLSServer` (тело `hello`); шлюз на зарезервированных портах + `agent.Start`; `http.Client{Transport: &http.Transport{Proxy: http.ProxyURL("http://"+connectAddr), TLSClientConfig: InsecureSkipVerify}}`; GET на TLS-сервер → 200, тело `hello`. `defer agent.Stop()`, `cancel()` контекста шлюза.

- [ ] **Step 2: `TestAgentReconnect`**

Первый `agent.Start`; второй `agent2.Start` с тем же токеном → E2E-запрос проходит (сессия заменена); `Stop()` обоих.

- [ ] **Step 3: `TestTunnelSurvivesHandshakeDeadline`**

Цель — TCP-сервер (не TLS, чтобы не гнать лишнее): шлёт клиенту по байту каждые 500ms в течение 16s (дольше handshake-deadline шлюза 15s). Клиент читает через прокси все байты до EOF. PASS = все 32 байта получены без обрыва. Доказывает, что deadline снят и idle-watchdog не путает односторонний поток с простоем.

- [ ] **Step 4: Проверка**

Run: `nix-shell --run 'go test -race .'`
Expected: PASS, все три теста.

### Task 6: CLI, README, финальная проверка

**Files:**
- Create: `cmd/gateway/main.go`, `cmd/agent/main.go`, `README.md`

**Interfaces:**
- Consumes: всё выше.

- [ ] **Step 1: `cmd/gateway/main.go`**

Флаги: `-connect-addr` (`:8080`), `-agent-addr` (`:9090`), `-token` (обязательный, иначе log.Fatal). `signal.NotifyContext(SIGINT, SIGTERM)` → `server.ListenAndServe(ctx)`; завершение без зависаний.

- [ ] **Step 2: `cmd/agent/main.go`**

Флаги: `-token`, `-endpoint` (оба обязательные). `agent.New()`, `Start`; блокировка на сигнале SIGINT/SIGTERM → `Stop()`.

- [ ] **Step 3: README.md (≤ 0.5 стр.)**

Запуск: `nix-shell`, `make run-gateway` + `make run-agent` в двух терминалах, проверка `curl -x http://localhost:8080 https://example.com`. Решения: yamux (зрелость, keepalive), `Start()` асинхронный. 3 прод-риска на Android: Doze/фоновые ограничения (foreground service + keepalive), смена сетей/NAT (реконнект с бэкоффом), отсутствие TLS агент-шлюз (mTLS/WireGuard).

- [ ] **Step 4: Финальная проверка**

Run: `nix-shell --run 'go vet ./... && go test -race ./...'`
Expected: PASS. Затем ручной прогон curl через реальные бинарники: 200 и корректный ответ.

- [ ] **Step 5: Commit — только по явной просьбе пользователя**

---

## Self-Review Notes

- **Spec coverage:** §1 CONNECT/curl → Tasks 4,6; мультиплексор → 3,4; фрейминг → 2; SDK API + gomobile → 3, Makefile; таймауты §5 → 2,3,4; shutdown → 3,4,6; семафор → 3; тесты §7 → 3,4,5; README → 6; Makefile/aar → 1,6; shell.nix → 1. Покрыто.
- **Type consistency:** `relay.ReadLine/WriteLine/Proxy/StatusOK`, `agent.New/Start/Stop`, `gateway.Server{ConnectAddr,AgentAddr,Token}.ListenAndServe(ctx)` — совпадают во всех задачах.
- **Proportion:** план ≈ спеки по объёму, тела только там, где сигнатура не определяет алгоритм (Proxy/watchdog).
