// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Avro Consumer
// KafkaAvroConsumer.h - Kafka consumer with Avro deserialisation via Schema Registry
//
// This class combines KafkaConsumer with Avro deserialization:
//   1. Pulls raw messages from Kafka (KafkaConsumer).
//   2. Parses the Confluent wire-format framing (magic byte + schema ID).
//   3. Fetches the schema from the Schema Registry by schema ID (cached).
//   4. Decodes the Avro binary payload into a flat field map (AvroDeserializer).
//
// Messages that fail framing validation or deserialization are still included
// in the output with a non-empty 'error' field — they are not silently dropped.
//
// Dependencies (via vcpkg):
//   - librdkafka         (vcpkg install librdkafka:x64-windows)
//   - curl               (vcpkg install curl:x64-windows)
//   - nlohmann-json      (vcpkg install nlohmann-json:x64-windows)
//   - avro-cpp           (vcpkg install avro-cpp:x64-windows)

#ifndef _KAFKA_AVRO_CONSUMER_H_
#define _KAFKA_AVRO_CONSUMER_H_

#include "KafkaConsumer.h"   // KafkaMessageHeader, KafkaCommitOffset

#include <string>
#include <vector>
#include <memory>
#include <cstdint>

// Forward declarations — full headers included in .cpp only
class SchemaRegistryClient;
class AvroDeserializer;

// A single message received from Kafka and deserialized from Avro.
//
// If deserialization fails, 'error' is non-empty and 'jsonPayload' is empty.
// All other metadata fields (topic, partition, offset, key, headers) are
// always populated regardless of deserialization outcome.
//
// 'jsonPayload' is a JSON object string with the decoded Avro record.
// Nested records, arrays, maps, enums, and unions are represented as their
// natural JSON equivalents.
struct KafkaAvroConsumedMessage
{
   std::string                     topic;
   int32_t                         partition = -1;
   int64_t                         offset = -1;
   int64_t                         timestamp = -1;  // ms since Unix epoch (-1 if unavailable)

   // Raw string key by default. If key Avro-decoding has been enabled via
   // KafkaAvroConsumer::setKeyAvroEnabled(), this holds the decoded value
   // instead: a JSON object string for a RECORD key schema, or the plain
   // decoded value (unquoted) for a primitive key schema — see keySchemaId.
   std::string                     key;
   int32_t                         keySchemaId = -1;  // schema ID from the key's own framing (-1 if key Avro-decoding is disabled)

   int32_t                         schemaId = -1;
   std::string                     jsonPayload;        // decoded Avro payload as JSON (empty on error)
   std::vector<KafkaMessageHeader> headers;
   std::string                     error;              // non-empty if value and/or key deserialization failed
};

// KafkaAvroConsumer
//
// Typical usage:
//   KafkaAvroConsumer consumer;
//   consumer.setBroker("localhost:9092");
//   consumer.setTopic("orders");
//   consumer.setGroupId("my-group");
//   consumer.setSchemaRegistryUrl("http://localhost:8081");
//
//   if (!consumer.connect()) { ... }
//
//   auto msgs = consumer.consume(100, 3000);
//   for (auto &msg : msgs) {
//       if (!msg.error.empty()) { // handle error }
//       else {
//           std::cout << msg.fields["orderId"] << "\n";
//       }
//   }
//
//   consumer.disconnect();
class KafkaAvroConsumer
{
public:
   KafkaAvroConsumer();
   ~KafkaAvroConsumer();

   // Not copyable
   KafkaAvroConsumer(const KafkaAvroConsumer &) = delete;
   KafkaAvroConsumer &operator=(const KafkaAvroConsumer &) = delete;

   // Sets the Kafka broker address(es). e.g. "localhost:9092"
   void setBroker(const std::string &broker);

   // Sets the Kafka topic to consume from.
   void setTopic(const std::string &topic);

   // Sets a specific partition to consume from. 
   // Default: -1 (not set).
   //
   // -1:   subscribe mode: rd_kafka_subscribe() is used and the broker
   //       assigns partitions within the consumer group.
   //       group.id is mandatory in this mode.
   //
   // >= 0: assign mode: rd_kafka_assign() is used to consume directly
   //       from the given partition. group.id is not required.
   void setPartition(int32_t partition);

   // Sets the consumer group ID. Required.
   void setGroupId(const std::string &groupId);

   // Sets the client ID reported to the broker.
   // Useful for identifying this consumer instance in broker logs and monitoring.
   // e.g. "my-service-consumer-1"
   void setClientId(const std::string &clientId);

   // Sets an individual librdkafka configuration property.
   // e.g. setKafkaProperty("auto.offset.reset", "earliest")
   void setKafkaProperty(const std::string &property, const std::string &value);

   // Sets the timeout in seconds for Kafka poll and HTTP operations.
   // Default: 10 seconds.
   void setTimeout(int timeoutSeconds);

   // Sets the base URL of the Schema Registry. e.g. "http://localhost:8081"
   // Required — must be called before connect().
   // 'user'/'password' are optional HTTP Basic-Auth credentials — leave both
   // empty if the Schema Registry does not require authentication.
   void setSchemaRegistryUrl(const std::string &url, const std::string &user = "", const std::string &password = "");

   // Clears the local schema cache, forcing fresh registry lookups.
   void invalidateSchemaCache();

   // Enables Avro-decoding of the message key (default: disabled — 'key' is
   // the raw string as received from Kafka).
   //
   // When enabled, consume() parses the Confluent wire-format framing on the
   // key too and fetches its schema from the Schema Registry by the embedded
   // schema ID (same mechanism as the value — no local key schema needs to
   // be configured). Keys that are not Confluent-framed Avro will fail to
   // decode; see KafkaAvroConsumedMessage::error.
   void setKeyAvroEnabled(bool enable);

   // Subscribes to the topic and prepares the consumer.
   // Returns false on failure — call getErrorMessage() for details.
   bool connect();

   // Commits pending offsets and closes the consumer.
   void disconnect();

   // Returns true if currently connected and subscribed.
   bool isConnected() const;

   // Polls for up to maxMessages, waiting up to timeoutMs per poll round.
   // Appended messages are stored in 'messages'.
   //
   // Each message is deserialized from Avro using the schema fetched from
   // the Schema Registry by the schema ID embedded in the wire-format payload.
   // Messages that fail deserialization are included with a non-empty 'error'
   // field — they are not silently dropped.
   //
   // Returns false on Kafka poll error — call getErrorMessage() for details.
   // On partial success (some messages received before the error),
   // 'messages' contains the messages read so far and false is returned.
   bool consume(int maxMessages, int timeoutMs, std::vector<KafkaAvroConsumedMessage> &messages);

   // Commits the supplied offsets to the broker synchronously.
   // Only useful when auto-commit is disabled (setAutoCommit(false)).
   //
   // Each entry specifies the exact topic/partition/offset to commit.
   // The offset value must be the next offset to fetch (last consumed + 1).
   //
   // Returns false on error — call getErrorMessage() for details.
   bool commitSync(const std::vector<KafkaCommitOffset> &offsets);

   std::string getErrorMessage() const;

private:
   std::unique_ptr<KafkaConsumer>        m_consumer;
   std::unique_ptr<SchemaRegistryClient> m_schemaRegistry;
   std::unique_ptr<AvroDeserializer>     m_deserializer;

   std::string m_broker;
   std::string m_topic;
   int         m_timeoutSec = 10;
   bool        m_keyAvroEnabled = false;

   std::string m_errorMessage;
};

#endif // _KAFKA_AVRO_CONSUMER_H_