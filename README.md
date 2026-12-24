# bdx — Bit inDeX

Глобальный поиск по файлам в публичных торрентах: индекс раздаётся как торрент,
клиент читает только нужные страницы и стримит файл сразу из нескольких роёв.

Спека: https://claude.ai/artifact/72ihrFEVYQ7rdpATgKEj4T

## Эксперименты

- `exp/01-paged-search` — постраничный поиск: SQLite FTS5 против своего инвертированного индекса.
  Запуск: `exp/01-paged-search/run.sh`, результаты: `exp/01-paged-search/RESULTS.md`.

- `exp/02-torrent-search` — тот же индекс через настоящий торрент с симуляцией задержки сети
  (libtorrent против своего клиента протокола). Запуск: `exp/02-torrent-search/run.sh [N] [RTT]`,
  результаты: `exp/02-torrent-search/RESULTS.md`. Нужен системный `/usr/bin/python3` с libtorrent (скрипт вызывает его сам).

- `exp/03-dht-crawl` — скорость сбора infohash краулером `crawler/` (Rust).
  Запуск: `exp/03-dht-crawl/run.sh [SECONDS] [PPS]`, результаты: `exp/03-dht-crawl/RESULTS.md`.

- `exp/04-r2-segments` — синтетический дамп с файлами → сегментный индекс → поиск по HTTP Range (R2).
  Запуск: `exp/04-r2-segments/run.sh`, заливка: `exp/04-r2-segments/upload_r2.sh`.

- `exp/05-two-round` — индекс только из статических файлов: максимум 2 раунда, опечатки и префиксы.
  Запуск: `exp/05-two-round/run.sh`, заливка: `exp/05-two-round/upload.sh`, результаты: `exp/05-two-round/RESULTS.md`.

- `exp/06-peer-reach` — охват пиров краулером: поиск у соседей, uTP, MSE, PEX, holepunch, WebTorrent.
  Запуск: `exp/06-peer-reach/run.sh`, результаты: `exp/06-peer-reach/RESULTS.md`. Самотест против libtorrent и WebTorrent: `selftest.sh`.
- `exp/07-dht-refresh` — сколько стоит держать свежей картину «у кого что есть» в DHT: полный поиск против обновления по запомненным узлам.
  Запуск на сервере: `exp/07-dht-refresh/run.sh start|status|fetch`, результаты: `exp/07-dht-refresh/RESULTS.md`.
- `exp/08-dial-budget` — метаданные при лимите новых соединений: стратегии подключения на одних заданиях.
  Запуск: `exp/08-dial-budget/run.sh`, результаты: `exp/08-dial-budget/RESULTS.md`.
- `exp/10-rebuild` — пересборка опубликованного индекса в сегменты по 250 тыс. раздач и переключение прода на них.
  Запуск: `exp/10-rebuild/run.sh` (с последнего среза) или `run.sh full`, результаты: `exp/10-rebuild/RESULTS.md`.
- `exp/11-index-stats` — статистика индекса (раздачи, файлы, склейка по размеру, пиры) и краулера для дашборда.
  Запуск: `exp/11-index-stats/run.sh`, дашборд и срез: `exp/11-index-stats/RESULTS.md`.

## Клиент

- `client-rs/` — музыкальный клиент `bdx-music` на Rust: поиск по индексу, выбор лучшего качества, проигрывание во время
  скачивания через свою BitTorrent-библиотеку. Установка: `client-rs/install.sh`, запуск: `bdx-music [запрос]` (нужен mpv).
  Видео: `bdx-video [запрос]` — фильмы и серии, тот же клиент, mpv открывает окно.

## Окружение

- `.venv` — Python с apsw (`python3 -m venv .venv && .venv/bin/pip install apsw`).
- `data/raw` — скачанные данные (torrents.csv), `data/idx` — собранные индексы. Обе папки воспроизводимы.
- `dist/` — распределённый bdx: приёмник метаданных (Worker), сборщик `collect`, подпись манифеста, зеркала (`mirror`), несколько издателей, указатель в DHT (BEP 46) и сегменты-торренты. Итоги — `dist/README.md`.
