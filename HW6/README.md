# HW6 — Smart Warehouse, пункты 1–7

## Запуск

Из каталога HW6:

```bash
docker-compose up --build
```

WMS принимает события по адресу `http://localhost:8007/events` и отправляет их
в Kafka. Consumer читает Kafka и записывает состояние в Cassandra.
Bootstrap автоматически создаёт топики и таблицы, регистрирует Avro-схему
`schemas/warehouse_event_v1.avsc` в Schema Registry под именем
`warehouse-events-value`. Повторный запуск: `docker-compose up`.

Используются один Kafka broker, одна партиция и одна нода Cassandra с RF=1 и
consistency level `ONE`. Одна партиция обеспечивает последовательную обработку
операций, в том числе заказов с несколькими товарами. Данные и offsets сохраняются
в volumes. Команда `docker-compose down -v` удаляет эти данные.

Если Docker настроен на удалённый компьютер, добавьте перед командами
`DOCKER_CONTEXT=default`, чтобы использовать локальный Docker.

## Отправка событий

```bash
curl -sS http://localhost:8007/events -H 'Content-Type: application/json' -d '{"event_id":"demo-001","event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
```

`event_id` и `timestamp` создаются автоматически, если не переданы.
Timestamp задаётся в ISO 8601 с часовым поясом, например `2026-04-01T12:00:00Z`.
Ответ `202` подтверждает публикацию в Kafka. Состояние обновляется асинхронно.
Повторите запрос с тем же `event_id`, чтобы проверить отсутствие двойного начисления.

| Событие | Поля операции | Изменение |
| --- | --- | --- |
| `PRODUCT_RECEIVED` | `product_id`, `zone_id`, `quantity` | Доступное количество увеличивается |
| `PRODUCT_SHIPPED` | `product_id`, `zone_id`, `quantity` | Доступное количество уменьшается |
| `PRODUCT_MOVED` | `product_id`, `from_zone`, `to_zone`, `quantity` | Доступное количество переносится между зонами |
| `PRODUCT_RESERVED` | `product_id`, `zone_id`, `quantity` | Доступное уменьшается, резерв увеличивается |
| `PRODUCT_RELEASED` | `product_id`, `zone_id`, `quantity` | Резерв уменьшается, доступное увеличивается |
| `INVENTORY_COUNTED` | `product_id`, `zone_id`, `counted_quantity` | Устанавливается доступное количество |
| `ORDER_CREATED` | `order_id`, `items` | Заказ `CREATED`, резервирование всех позиций |
| `ORDER_COMPLETED` | `order_id` | Заказ `COMPLETED`, списание его резервов без изменения доступного количества |

Позиция в `items`: `{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}`.
Количество должно быть положительным; результат инвентаризации может быть нулём.
Недостаток товара или резерва считается ошибкой. Заказ проверяется целиком до записи.

## Таблицы и ключи

| Таблица | Partition key | Clustering key | Назначение |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остатки товара в одной или во всех его зонах |
| `inventory_by_product` | `product_id` | — | Общие доступное и зарезервированное количества |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары в зоне |
| `orders` | `order_id` | — | Статус и позиции заказа |
| `processed_events` | `event_id` | — | Проверка повтора и завершение прерванной записи |

Partition key выбирает данные нужного товара, зоны, заказа или события.
Clustering key позволяет найти отдельную строку внутри партиции.
Остатки денормализованы для поиска по товару и по зоне. Готовые агрегаты позволяют
получить общий остаток без чтения всех зон. JOIN и `ALLOW FILTERING` не используются.

```bash
docker-compose exec cassandra cqlsh
```

```sql
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001';
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-001';
SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A';
SELECT * FROM warehouse.orders WHERE order_id = 'ORDER-001';
```

## Как обрабатывается событие

1. Consumer группы `warehouse-state-consumer` проверяет `event_id` и пропускает
   уже обработанный. Автоматический commit отключён.
2. Проверяет timestamp: он должен быть строго новее последнего события каждого
   затронутого товара и заказа. Старое или равное время означает пропуск всего события.
3. Рассчитывает новые остатки, сохраняет их в `processed_events` со статусом
   `PENDING` и записывает все связанные таблицы одним `LOGGED BATCH`.
4. После успешной записи отмечает событие завершённым и синхронно коммитит offset.
   Если событие не удалось обработать, оно отправляется в DLQ; commit выполняется
   после подтверждения публикации в DLQ.

При сбое незавершённая запись повторяется с сохранёнными итоговыми значениями и
тем же write timestamp. Например, повторно записывается остаток 100, а не прибавляется
ещё 100. Это предотвращает двойное начисление между записью и commit.
Logged batch обеспечивает применение всех изменений; изоляции внешних чтений между
разными партициями во время его выполнения нет. Следующее событие обрабатывается
только после завершения предыдущего.

При временной недоступности инфраструктуры offset не коммитится. Consumer
перезапускается и повторяет событие после восстановления подключения.
В логах выводятся `event_id`, `event_type`, `partition`, `offset` и результат:

```bash
docker-compose logs -f consumer
```

## DLQ

В `warehouse-events-dlq` сохраняются полное исходное событие, причина и код ошибки,
время ошибки, исходные topic, partition и offset. Если Avro не удалось декодировать,
сохраняются исходные bytes в Base64.

```bash
curl -sS http://localhost:8007/events -H 'Content-Type: application/json' -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":-5}'
```

```bash
docker-compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning
```

## Проверка

```bash
./scripts/test.sh
```

Скрипт запускает систему и восемь интеграционных тестов: все типы событий,
идемпотентность, согласованность таблиц, события вне порядка, DLQ, заказы,
повтор прерванной записи и регистрация Avro-схемы.
Затем останавливает consumer, отправляет событие, перезапускает Cassandra и
запускает consumer снова. Проверяются сохранность данных и обработка накопленного
события с последнего закоммиченного offset.
