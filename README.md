# Rust UCaaS Platform (Cargo Workspace)

## Системные зависимости

- **Arch Linux / CachyOS**:
  ```bash
  sudo pacman -S cmake clang opus
  ```
- **Ubuntu / Debian**:
  ```bash
  sudo apt update && sudo apt install -y cmake clang libclang-dev libopus-dev pkg-config
  ```

## Исправление сборки whisper-rs на Clang 22+

В проекте уже добавлен файл `.cargo/config.toml` с переменной `WHISPER_DONT_GENERATE_BINDINGS = "1"`, а `whisper-rs` обновлен до версии `0.16`.

Если вы распаковали архив поверх старой директории, выполните очистку кэша:
```bash
cargo clean -p whisper-rs-sys -p whisper-rs
cargo build
```

## Запуск инфраструктуры и сервисов

1. Запустите NATS:
   ```bash
   docker run -d --name nats -p 4222:4222 nats:latest
   ```

2. Скачайте модель Whisper:
   ```bash
   mkdir -p models
   curl -L https://huggingface.co/ggerganov/whisper.cpp/resolve/main/ggml-base.bin -o models/ggml-base.bin
   ```

3. Запустите микросервисы (в разных терминалах):
   ```bash
   cargo run -p signaling-server
   cargo run -p media-sfu
   cargo run -p sip-gateway
   cargo run -p ai-worker
   ```

4. Откройте тестовый клиент:
   ```bash
   python3 -m http.server 8000
   ```
   Перейдите в браузере по адресу `http://localhost:8000`.
