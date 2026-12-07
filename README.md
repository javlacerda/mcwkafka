# 📦 MCWKafka

MCWKafka is an Omnis Studio xComp that provides integration with Apache Kafka using librdkafka,
including Avro serialisation through a Confluent-compatible Schema Registry.


## Features
- Kafka Producer and Consumer (plain text / binary payloads)
- Avro Producer and Consumer with Schema Registry (Confluent wire format)
- Transactional producers
- Batch messaging, with partition / offset / timestamp returned for every message
- Headers support
- Manual or automatic offset commit
- Broker utilities (list topics) and Schema Registry utilities (subjects, schemas, registration)
- Any librdkafka property can be set with `$setproperty` ([list of properties](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md))


## Objects

| Object | Purpose |
|---|---|
| `MCWKafkaProducer` | Produces messages |
| `MCWKafkaConsumer` | Consumes messages |
| `MCWKafkaAvroProducer` | Produces messages serialised with Avro (JSON in, Avro out) |
| `MCWKafkaAvroConsumer` | Consumes Avro messages (Avro in, JSON out) |
| `MCWKafkaUtils` | Lists the topics of a broker |
| `MCWSchemaUtils` | Queries and registers schemas in the Schema Registry |

Every method returns `kTrue` on success. On failure it returns `kFalse` and `$geterrormessage()` describes the error.

### Producers
```
Do oProducer.$setbroker("localhost:9092")
Do oProducer.$settopic("orders")
Do oProducer.$connect() Returns lOk
Do oProducer.$produce(lMessage, lKey, -1, lHeaders, lResult) Returns lOk   ;; lResult: Offset, Partition, Timestamp
Do oProducer.$disconnect()
```
- `$producefromlist(messages)` sends a batch. The list must have at least 7 columns:
  1. Message, 2. Key, 3. Partition (-1 = automatic), 4. Headers (list: Name, Value),
  5. Sent (filled), 6. Offset (filled), 7. Partition (filled).
- A message with an empty key is sent with a *null* key, so messages without key are spread across partitions.
- A batch either succeeds completely or returns `kFalse`. The result is decided only by the broker delivery
  reports; transient client errors (e.g. a broker reconnect) do not fail a batch that was delivered.
- Messages that cannot be confirmed within the timeout (`$settimeout`, default 10 s) are removed from the
  queue and reported as not sent. Messages that were in flight may still have reached the broker — set
  `$setproperty("enable.idempotence", "true")` to avoid duplicates when resending.
- `$settopic` can also be called while connected: the following `$produce` calls use the new topic.
- Transactions: `$settransactionalid` (before `$connect`), then `$begintransaction`, `$produce...`,
  `$committransaction` or `$aborttransaction`. When a transactional call fails, the error message says
  what to do next: abort the transaction, retry, or reconnect (fatal error).

### Consumers
```
Do oConsumer.$setbroker("localhost:9092")
Do oConsumer.$settopic("orders")
Do oConsumer.$setgroupid("my-group")
Do oConsumer.$connect() Returns lOk
Do oConsumer.$consume(100, 5000, lMessages) Returns lOk
;; Process lMessages FIRST, then check lOk / $geterrormessage()
```
- `$consume(maxmessages, timeoutms, messages)` waits at most `timeoutms` in total and returns a list with
  Topic, Offset, Partition, Timestamp, Key, Message and Headers (the Avro consumer adds an **Error** column).
- **The list is always filled, even when `$consume` returns `kFalse`.** These messages were already read
  from Kafka and, with auto-commit, their offsets may already be committed — always process them.
- End of partition, timeouts and broker reconnects are not errors.
- `$connect` checks that the broker is reachable within the timeout set by `$settimeout` (default 10 s).
- `$setpartition(n)` consumes a single partition (assign mode); `-1` (default) uses the consumer group (subscribe mode).
- `$settopic`, `$setgroupid`, `$setclientid` and `$setpartition` only take effect at `$connect`; calling them
  while connected returns `kFalse` — call `$disconnect` first.
- For at-least-once processing use `$setproperty("enable.auto.commit", "false")` and call
  `$commit(topic, partition, offset)` with the offset of the **last processed** message after processing it.
- A cell with no timestamp available is left empty.

### Avro
- Schema Registry: `$setschemaregistryurl(url[, user, password])` is mandatory before `$connect`.
- Producer:
  - `$setschema(schema)` — with a local schema, that exact schema is always used: its ID is reused if it
    is already registered under the subject (`<topic>-value`), otherwise it is registered.
  - Without a local schema, the latest version of the subject is used (it must exist).
  - `$setkeyschema(schema)` serialises the key with Avro too (subject `<topic>-key`).
- Consumer: the schema is fetched by the ID embedded in each message. `$setkeyavroenabled(kTrue)` decodes Avro keys.
  A message that cannot be deserialised is still returned, with an empty Message and the reason in the
  Error column; `$consume` then returns `kFalse`.

JSON → Avro conversion (producer):

| Avro type | Accepted JSON |
|---|---|
| record | object; missing fields take the schema `default`, nullable fields without default become `null`, any other missing field is an error |
| union | the value is matched to the branch of its type (or converted); `{"<type>": value}` selects a branch explicitly |
| int / long | integer, integral number (`5.0`) or numeric string (`"5"`); out of range or `1.7` is an error |
| float / double | number or numeric string |
| boolean | `true`/`false`, `"true"`/`"false"`, `"1"`/`"0"`, `1`/`0` |
| string | string (numbers, booleans, objects and arrays are sent as their JSON text) |
| enum | one of the symbols |
| bytes / fixed | string (raw bytes; fixed must have the exact size) |
| decimal | number or string, e.g. `99.9` or `"99.90"`; more decimal places than the scale is an error |
| date | days since epoch or `"YYYY-MM-DD"` |
| time-millis / time-micros | number or `"HH:MM[:SS[.fff]]"` |
| timestamp-\* / local-timestamp-\* | number or `"YYYY-MM-DD[THH:MM[:SS[.fff]]][Z\|+HH:MM]"` — **without offset the value is taken as UTC** |

Conversion errors name the offending field, e.g. `items[2].qty: expected int, got string "abc"`.

Avro → JSON (consumer): decimals are returned as strings with their exact value (`"99.90"`);
date/time/timestamp types are returned as numbers.

### Utilities
- `MCWKafkaUtils`: `$setbroker`, `$connect`, `$gettopics(list)`, `$setincludeinternaltopics`.
- `MCWSchemaUtils`: `$setschemaregistryurl(url[, user, password])` (mandatory) and `$settimeout` (any order), then `$getsubjects`,
  `$getschemabysubject`, `$getschemabyid`, `$registerschema`.


## Requirements
- Windows x64
- Visual Studio 2022
- vcpkg, static libraries (`x64-windows-static`):
  - librdkafka, with the `ssl`, `zlib` and `zstd` features — `ssl` is required for TLS and SASL SCRAM
    (without it: "No provider for SASL mechanism SCRAM-SHA-256"); `zlib`/`zstd` for compressed messages
  - curl
  - nlohmann-json
  - avro-cpp


## Installation
```bash
git clone https://github.com/microsoft/vcpkg
cd vcpkg
bootstrap-vcpkg.bat
vcpkg install "librdkafka[ssl,zlib,zstd]:x64-windows-static" curl:x64-windows-static nlohmann-json:x64-windows-static avro-cpp:x64-windows-static
vcpkg integrate install
```
If librdkafka is already installed without these features, reinstall it with
`vcpkg install "librdkafka[ssl,zlib,zstd]:x64-windows-static" --recurse`.


## Changelog

### 1.14
- Producer: fixed memory corruption when a batch failed or timed out with messages still queued.
- Producer: transient client errors no longer make a delivered batch fail.
- Producer: transactions return an error instead of crashing when called before `$connect`.
- Producer: messages with an empty key are sent with a null key.
- Consumer: messages read before an error are always returned; transient errors no longer end `$consume`.
- Consumer: `timeoutms` is now the total time of `$consume`; `$connect` checks that the broker is reachable.
- Avro: optional (union) fields are now encoded correctly — previous versions produced invalid Avro for them.
- Avro: schema defaults, `fixed`, `decimal`, ISO dates/timestamps and map values are supported;
  invalid or missing values are reported with the field path instead of being sent as zero.
- Avro: nested records inside unions are now deserialised correctly.
- Avro consumer: new Error column; one bad message no longer hides the rest of the batch.
- Avro producer: the local schema is used even when the subject has a newer version; subjects are URL-encoded.
- Schema utilities: no longer crash when called before the URL is set; settings can be given in any order.
- Schema utilities: `$seturl` and `$setcredentials` replaced by `$setschemaregistryurl(url[, user, password])`,
  the same method used by the Avro producer and consumer.
- Error messages include the cause reported by librdkafka (e.g. connection refused, unknown host, SSL/SASL failure),
  not only a generic "Broker transport failure".
- `$settimeout` must be greater than zero (a negative value could block Omnis indefinitely).
- Producer: `$settopic` while connected switches to the new topic; the Avro producer resolves the schema
  again after `$settopic` or `$setschemaregistryurl` (it kept using the previous one).
- Producer: failed transactional calls say whether to abort, retry or reconnect.
- Consumer: `$settopic`, `$setgroupid`, `$setclientid` and `$setpartition` return `kFalse` while connected
  (they were silently ignored); `$setpartition` now returns a boolean.
