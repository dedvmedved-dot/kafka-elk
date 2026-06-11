# Kafka + ELK Stack — Очередь логов с брокером сообщений

## Содержание

1. [Цель проекта](#1-цель-проекта)
2. [Архитектура решения](#2-архитектура-решения)
3. [Технологический стек](#3-технологический-стек)
4. [Создание инфраструктуры](#4-создание-инфраструктуры)
5. [Развёртывание Kafka](#5-развёртывание-kafka)
6. [Топики Kafka](#6-топики-kafka)
7. [Сбор логов: Filebeat → Kafka](#7-сбор-логов-filebeat--kafka)
8. [Обработка: Logstash → Elasticsearch](#8-обработка-logstash--elasticsearch)
9. [Визуализация: Kibana](#9-визуализация-kibana)
10. [Путь лога](#10-путь-лога)
11. [Пройденные трудности](#11-пройденные-трудности)
12. [Проверка работы](#12-проверка-работы)
13. [Структура проекта и описание файлов](#13-структура-проекта-и-описание-файлов)

---

## 1. Цель проекта

Создать систему централизованного сбора логов с использованием **Apache Kafka** как промежуточной очереди между агентами сбора (Filebeat) и системой хранения/визуализации (ELK Stack).

**Задание повышенной сложности:** Kafka и ELK развёрнуты в кластерном режиме.

**Компоненты:**
- **Kafka Cluster** — 3 ноды, топики nginx и wordpress (2 partitions, 2 replicas)
- **Filebeat** — сбор логов с nginx-1, nginx-2, wp-server
- **Logstash** — чтение из Kafka, запись в Elasticsearch
- **Elasticsearch Cluster** — 3 ноды
- **Kibana** — визуализация логов
- **WordPress** — источник логов

---

## 2. Архитектура решения

##Схема: Архитектура Kafka + ELK Cluster
![Архитектура](screenshots/Architecture.svg)

Система построена по классической событийно-ориентированной архитектуре (event-driven):

**Слой источников (Producers):** Filebeat на каждом сервере читает лог-файлы и отправляет их в Kafka. Используется два топика: `nginx` для логов веб-сервера и `wordpress` для логов WordPress.

**Слой очереди (Broker):** Kafka кластер из 3 нод принимает сообщения, распределяет их по партициям и реплицирует для отказоустойчивости. Это ключевой компонент, обеспечивающий буферизацию и надёжную доставку.

**Слой обработки (Consumer):** Logstash читает сообщения из Kafka, разделяет их по типу (nginx/wordpress) и записывает в разные индексы Elasticsearch.

**Слой хранения:** Elasticsearch кластер из 3 нод хранит логи и обеспечивает быстрый полнотекстовый поиск.

**Слой визуализации:** Kibana подключается к Elasticsearch и предоставляет веб-интерфейс для просмотра и анализа логов.

---

## 3. Технологический стек

##Схема: Технологический стек
![Технологический стек](screenshots/TechStack.svg)

| Технология | Версия | Роль |
|-----------|--------|------|
| Apache Kafka | 3.6.0 | Распределённый брокер сообщений |
| Apache Zookeeper | 3.6.0 | Координация кластера Kafka |
| Elasticsearch | 8.12.0 | Хранение и поиск логов |
| Logstash | 8.12.0 | Обработка и маршрутизация логов |
| Kibana | 8.12.0 | Визуализация логов |
| Filebeat | 8.12.0 | Сбор логов с серверов |
| Terraform | 1.12 | Создание инфраструктуры |
| Ansible | - | Настройка серверов |

---

## 4. Создание инфраструктуры

Инфраструктура создана с помощью Terraform + KVM/libvirt:

| ВМ | Назначение | RAM | CPU |
|----|-----------|-----|-----|
| kafka-node1 | Kafka + Zookeeper | 2 GB | 2 |
| kafka-node2 | Kafka + Zookeeper | 2 GB | 2 |
| kafka-node3 | Kafka + Zookeeper | 2 GB | 2 |
| logstash | Logstash | 2 GB | 2 |
| wp-server | WordPress + Filebeat | 1 GB | 1 |

---

## 5. Развёртывание Kafka

Kafka развёрнут в кластерном режиме на 3 нодах. Каждая нода запускает:
- **Zookeeper** — координация кластера (порт 2181)
- **Kafka Broker** — приём и хранение сообщений (порт 9092)

Ключевые настройки `server.properties`:
```
broker.id=1 (2, 3)
listeners=PLAINTEXT://0.0.0.0:9092
zookeeper.connect=192.168.122.81:2181,192.168.122.82:2181,192.168.122.83:2181
num.partitions=2
default.replication.factor=2
```

---

## 6. Топики Kafka

##Схема: Топики Kafka
![Топики Kafka](screenshots/KafkaTopics.svg)

Создано два топика:

```bash
kafka-topics.sh --create --topic nginx --partitions 2 --replication-factor 2
kafka-topics.sh --create --topic wordpress --partitions 2 --replication-factor 2
```

| Топик | Partitions | Replicas | Назначение |
|-------|-----------|----------|------------|
| nginx | 2 (P0, P1) | 2 | Логи nginx-1, nginx-2 |
| wordpress | 2 (P0, P1) | 2 | Логи WordPress |

**Распределение партиций:**
- nginx: P0 → Leader=kafka-node1 (Replicas: 1,3), P1 → Leader=kafka-node2 (Replicas: 2,1)
- wordpress: P0 → Leader=kafka-node1 (Replicas: 1,2), P1 → Leader=kafka-node3 (Replicas: 3,2)

---

## 7. Сбор логов: Filebeat → Kafka

Filebeat установлен на трёх серверах и настроен на отправку логов в Kafka:

**nginx-1, nginx-2:**
```yaml
filebeat.inputs:
- type: log
  paths:
    - /var/log/nginx/access.log
    - /var/log/nginx/error.log
output.kafka:
  hosts: ["192.168.122.81:9092", "192.168.122.82:9092", "192.168.122.83:9092"]
  topic: "nginx"
```

**wp-server:**
```yaml
filebeat.inputs:
- type: log
  paths:
    - /var/log/apache2/access.log
    - /var/log/apache2/wordpress-access.log
output.kafka:
  hosts: ["192.168.122.81:9092", "192.168.122.82:9092", "192.168.122.83:9092"]
  topic: "wordpress"
```

---

## 8. Обработка: Logstash → Elasticsearch

##Схема: Решение проблемы фильтрации
![Решение Logstash](screenshots/LogstashFix.svg)

**Ключевая проблема:** При использовании одного Kafka input с фильтром `[kafka][topic]` все логи попадали в `other-logs-*`. 

**Решение:** Использовать два отдельных Kafka input с параметром `type`:

```ruby
input {
  kafka {
    topics => ["nginx"]
    type => "nginx"
  }
  kafka {
    topics => ["wordpress"]
    type => "wordpress"
  }
}

output {
  if [type] == "nginx" {
    elasticsearch { index => "nginx-logs-%{+YYYY.MM.dd}" }
  } else if [type] == "wordpress" {
    elasticsearch { index => "wordpress-logs-%{+YYYY.MM.dd}" }
  }
}
```

---

## 9. Визуализация: Kibana

Kibana доступна по адресу `http://192.168.122.176:5601`.

**Настройка Data Views:**
1. Stack Management → Kibana → Data Views
2. Create data view: `nginx-logs-*` (timestamp: @timestamp)
3. Create data view: `wordpress-logs-*` (timestamp: @timestamp)
4. Analytics → Discover → выбор data view

---

## 10. Путь лога

##Схема: Путь лога
![Путь лога](screenshots/LogFlow.svg)

1. **Генерация:** Nginx/Apache записывает событие в лог-файл
2. **Сбор:** Filebeat обнаруживает новую строку, читает её
3. **Отправка:** Filebeat отправляет JSON в Kafka (топик nginx или wordpress)
4. **Буферизация:** Kafka сохраняет сообщение в партиции, реплицирует
5. **Чтение:** Logstash-consumer читает сообщение из Kafka
6. **Индексация:** Logstash записывает в Elasticsearch (индекс nginx-logs-* или wordpress-logs-*)
7. **Визуализация:** Kibana показывает лог в Discover

---

## 11. Пройденные трудности

##Схема: Трудности и решения
![Трудности](screenshots/Challenges.svg)

| Проблема | Причина | Решение |
|----------|---------|---------|
| Kafka 3.6.1 — 404 | Ссылка устарела | Скачали 3.6.0 через браузер |
| Zookeeper: initLimit is not set | Неполный конфиг | Добавили initLimit=10, syncLimit=5, tickTime=2000 |
| Zookeeper: Permission denied | Права на логи | chown -R ubuntu:ubuntu /opt/kafka |
| ES ноды разъехались | IP изменились | Обновили discovery.seed_hosts |
| Logstash: все логи в other-logs | [kafka][topic] не работает | Раздельные input с type |
| Filebeat: no topic could be selected | %{[fields.app]} не подставляется | Указали topic явно |
| Kibana: License is not available | ES 8.x security | Добавили elasticsearch.username/password |
| WordPress: 404 Not Found | Конфиг Apache | DocumentRoot + AllowOverride All |

---

## 12. Проверка работы

### Результаты

```
=== Kafka топики ===
nginx       PartitionCount: 2  ReplicationFactor: 2
wordpress   PartitionCount: 2  ReplicationFactor: 2

=== Индексы Elasticsearch ===
nginx-logs-2026.06.11     — документы ✅
wordpress-logs-2026.06.11 — документы ✅

=== Filebeat ===
nginx-1: active ✅
wp-server: active ✅

=== Kibana ===
http://192.168.122.176:5601 — Data Views созданы, логи отображаются ✅
```

---

## 13. Структура проекта и описание файлов

```
kafka-elk/
├── terraform/
│   ├── main.tf              # Создание 5 ВМ (3 Kafka + Logstash + WordPress)
│   ├── outputs.tf           # IP-адреса
│   └── cloud-init.yaml      # Настройка SSH
├── ansible/
│   ├── inventory.ini        # Список серверов
│   ├── playbooks/
│   │   └── deploy.yml       # Плейбук развёртывания
│   └── roles/
│       ├── kafka/           # Роль: Kafka + Zookeeper
│       ├── logstash/        # Роль: Logstash
│       ├── filebeat-kafka/  # Роль: Filebeat → Kafka
│       └── wordpress/       # Роль: WordPress + Apache
├── create-index-patterns.sh # Скрипт создания Data Views в Kibana
├── screenshots/             # Схемы и скриншоты
└── README.md               # Документация
```

### Описание ключевых файлов

**`terraform/main.tf`** — создаёт 5 виртуальных машин через провайдер libvirt. Параметры ВМ: kafka-ноды (2 ГБ RAM, 2 CPU), logstash (2 ГБ RAM, 2 CPU), wp-server (1 ГБ RAM, 1 CPU).

**`ansible/roles/kafka/tasks/main.yml`** — устанавливает Java, скачивает и распаковывает Kafka 3.6.0, настраивает `server.properties` и `zookeeper.properties`, создаёт systemd-юниты, запускает Zookeeper и Kafka.

**`ansible/roles/kafka/templates/server.properties.j2`** — шаблон конфигурации Kafka с Jinja2-переменными. `broker.id` вычисляется из имени хоста (1, 2, или 3).

**`ansible/roles/logstash/templates/logstash.conf.j2`** — конфигурация Logstash с двумя отдельными Kafka input (для nginx и wordpress) и условным output в разные индексы Elasticsearch.

**`ansible/roles/filebeat-kafka/templates/filebeat-kafka.yml.j2`** — конфигурация Filebeat для отправки логов в Kafka. Для nginx указывается топик `nginx`, для WordPress — `wordpress`.

