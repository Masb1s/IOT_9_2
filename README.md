# Практична 9.2 — Smart Building Energy Management

Варіант 2  
Кузьменко Максим Артемович, оІк-43

## Про систему

Контейнеризована Edge/Cloud система моніторингу енергоспоживання та мікроклімату будівлі. Симулятор датчиків публікує телеметрію в MQTT, Edge обробляє її локально, Cloud приймає телеметрію та алерти, зберігає в InfluxDB, віддає через Flask API і візуалізує в Grafana.

Потік даних:

`sensor-simulator` → `building/sensors/#` → `edge-processor` → {Redis, InfluxDB `edge_telemetry`, `cloud/telemetry`, `building/alerts`} → `cloud-connector` → {InfluxDB `cloud_telemetry` / `cloud_alerts`, Flask API :5000} → Grafana :3000.

Зворотний канал: `POST /api/command` → `cloud/commands` → `edge-processor` → `building/commands/ack`.

## Розподіл Edge / Cloud

Edge:
- `sensor-simulator` (`iot-sensors`) — генерація даних: `power_total`, `hvac_power`, `indoor_temp`, `outdoor_temp`, `light_lux`, `occupancy`;
- `edge-processor` — обробка, кеш Redis, запис `edge_telemetry`, перевірка порогів, алерти, прийом команд;
- `redis-cache` — кеш останніх значень, історія, остання команда.

Cloud:
- `cloud-connector` — прийом телеметрії та алертів, запис в InfluxDB, API, веб-дашборд, відправка команд;
- `influxdb` — bucket `energy`;
- `grafana` — дашборд.

Транспорт: `mqtt-broker` (`eclipse-mosquitto:2`).

## MQTT-топіки

| Топік | Напрямок | Призначення |
|---|---|---|
| `building/sensors/#` | simulator → edge | телеметрія датчиків |
| `cloud/telemetry` | edge → cloud | оброблена телеметрія |
| `building/alerts` | edge → cloud | алерти при перевищенні порогів |
| `cloud/commands` | cloud → edge | команди з Cloud |
| `building/commands/ack` | edge → cloud | підтвердження команд |

## HTTP API (`http://localhost:5000`)

- `GET /api/health`
- `GET /api/dashboard/summary`
- `GET /api/sensors/<sensor_id>/data?range=10m`
- `POST /api/ingest`
- `POST /api/command`
- `GET /` — веб-дашборд

## Пороги (`edge/config.json`)

`power_total`: 4600 W, `hvac_power`: 2200 W, `indoor_temp`: 27.5 °C, `outdoor_temp`: 35.0 °C, `light_lux`: 950 lux, `occupancy`: 20.

При перевищенні формується алерт у `building/alerts`, Cloud зберігає його в `cloud_alerts`, Grafana показує на панелі `Cloud Alerts (power spikes)`.

## Запуск

```powershell
cd C:\Users\djbkfdj\Videos\practice9_2
docker compose up -d --build
docker compose ps
```

Адреси:
- Cloud Dashboard: `http://localhost:5000`
- Grafana: `http://localhost:3000` (`admin` / `admin`)
- InfluxDB: `http://localhost:8086` (`admin` / `adminpassword123`)
- MQTT: `localhost:1883`
- Redis: `localhost:6379`

## Перевірка

```powershell
docker compose ps
docker compose logs --tail=30 edge-processor
docker compose logs --tail=80 cloud-connector | Select-String "MQTT connected|CLOUD"
Invoke-RestMethod http://localhost:5000/api/health
Invoke-RestMethod http://localhost:5000/api/dashboard/summary
Invoke-RestMethod -Method Post -Uri http://localhost:5000/api/command -ContentType "application/json" -Body '{"command":"optimize_energy"}'
docker compose logs edge-processor | Select-String "Cloud command"
docker exec redis-cache redis-cli KEYS "*"
docker exec redis-cache redis-cli GET "edge:latest"
```

## Відповідність критеріям

| Критерій | Бали | Як реалізовано |
|---|---|---|
| Docker Environment | 0.5 | `docker-compose.yml` з 7 сервісами, спільна мережа `iot-net`, томи для InfluxDB/Grafana/Mosquitto, `depends_on`, `restart: unless-stopped` |
| IoT Sensor Simulator | 1.0 | 6 датчиків з реалістичними діапазонами, публікація в MQTT кожні 2 с, окремі топіки |
| Edge Processor | 2.0 | обробка в реальному часі, правила порогів, кеш Redis (`latest`, `history`, `sensor:*`), запис у InfluxDB, повторне підключення до MQTT, `restart` |
| Cloud Integration | 1.5 | прийом `cloud/telemetry` і `building/alerts`, запис у дві measurement, Flask API (health, summary, sensor history, ingest, command), синхронізація через MQTT |
| Visualization Dashboard | 1.0 | веб-дашборд на `:5000` (картки, графік з двома осями, кнопка команди), Grafana з 4 панелями, автооновлення 5 с |

## Що робив самостійно

- спроєктував розподіл Edge/Cloud і потік даних між сервісами;
- вивчив MQTT: топіки, QoS 1, підписки, публікації;
- визначив логіку Edge: порогові правила, формування алертів, обробка команд;
- зібрав контейнеризацію: Dockerfile на `python:3.11-slim`, `requirements.txt`, `docker-compose.yml`;
- налаштував InfluxDB (org, bucket, token) та провіженинг Grafana;
- налагодив запуск: вирішив конфлікт порту 1883 з локальним Mosquitto, виправив монтування томів Grafana, підібрав Flux-запити під measurement;
- перевірив роботу API, Redis-ключів, зворотного каналу команд та алертів.

## Декларація про використання ШІ

**Інструмент:** DeepSeek (chat.deepseek.com).

**Мета використання:** діагностика помилок запуску Docker (конфлікт порту 1883, помилки синтаксису в `processor.py`), допомога з Flux-запитами для панелей Grafana, шаблони Dockerfile і структура README.

**Промпти (основні):**
- «чому контейнер `edge-processor` постійно в `Restarting`, у логах `IndentationError` на line 145»;
- «Grafana показує No data, у дашборді запит на `sensor_data`, дані пишуться в `edge_telemetry` — як виправити Flux-запит»;
- «склади README для практичної 9.2 за шаблоном з описом архітектури та декларацією ШІ».

**Які фрагменти увійшли до роботи:**
- шаблони Dockerfile для Python-сервісів;
- Flux-запити для панелей Grafana;
- структура та частина тексту README.

**Власне доопрацювання:**
- перевірив запуск усіх 7 контейнерів і логи кожного сервісу;
- виправив порядок монтування томів Grafana (`grafana-data` перед `/var/lib/grafana/dashboards`);
- налаштував пороги в `edge/config.json` під реальні значення симулятора;
- перевірив MQTT-топіки, Redis-ключі, відповіді API та проходження команди Cloud → Edge;
- відредагував тексти, прибрав зайве, підігнав структуру README під свій проєкт