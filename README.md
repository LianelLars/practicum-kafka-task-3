# README — Kafka + Faust: блокировки пользователей и цензура слов

Этот проект поднимает **Kafka** и **Faust**-воркер, который:
- хранит персистентное состояние в `faust.Table`;
- **фильтрует** сообщения по блок-листам (сообщения от заблокированных отправителей не доходят до получателя);
- **цензурирует** запрещённые слова (маскирует как `***`);
- пишет результат в топик `filtered_messages`.

---

## 1) Описание классов и логики работы приложения

### Модели (`faust.Record`)

```python
class Message(faust.Record, serializer='json'):
    message_id: str
    sender: str
    recipient: str
    text: str
    ts: float

class BlockEvent(faust.Record, serializer='json'):
    user: str
    blocked: str
    action: str

class WordUpdate(faust.Record, serializer='json'):
    word: str
    action: str
```

### Таблицы состояния (`faust.Table`)

- `blocked_by_user[user] -> list[str]` — список заблокированных отправителей для каждого пользователя.
- `censored_words_table["all"] -> list[str]` — глобальный список запрещённых слов. Для ускорения применяется кэш регулярного выражения; кэш пересобирается при изменении списка.

### Топики Kafka

- `messages` — входящие сообщения (сырой поток).
- `blocked_users` — события блокировки/разблокировки.
- `censored_words` — изменения словаря цензуры.
- `filtered_messages` — сообщения после фильтрации и цензуры.

### Логика обработки (агенты)

1. **`on_block_events`** — слушает `blocked_users`, обновляет `blocked_by_user[user]`.
2. **`on_words_update`** — слушает `censored_words`, обновляет `censored_words_table["all"]` и сбрасывает кэш регэкспа.
3. **`process_messages`** — слушает `messages`:
   - если `msg.sender ∈ blocked_by_user[msg.recipient]` — сообщение **отбрасывается** (лог `Dropped ...`), в `filtered_messages` не попадает;
   - иначе маскирует запрещённые слова `***`  и публикует результат в `filtered_messages`.

---

## 2) Инструкция по запуску проекта

Требования: **Docker Desktop / Docker Compose**. Свободны порты: `2181`, `9092`, `8080`, `6066`.


## 3) Инструкция по тестированию

Рекомендуется пользоваться готовыми скриптами автотеста.

### Windows (`test.bat`)

Запуск из корня проекта:
```bat
cmd /c test.bat
```

Скрипт запускает Docker-Compose кластер, создаёт/проверяет топики, добавляет слова цензуры (`bad`, `ugly`), ставит блокировку (`bob` блокирует `alice`), публикует тестовые сообщения и читает `filtered_messages` ~10 секунд.

**Что вы увидите в консоли:**
- Сообщения с маской, например:
  ```json
  {"message_id":"t2","sender":"carol","recipient":"bob","text":"this is ***", ...}
  {"message_id":"t3","sender":"dave","recipient":"carol","text":"**** but true", ...}
  {"message_id":"t4","sender":"erin","recipient":"bob","text":"just hi", ...}
  ```
- Сообщений от `alice` к `bob` после блокировки **не будет**.
