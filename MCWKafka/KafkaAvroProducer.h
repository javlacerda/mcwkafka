// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// KafkaAvroProducer.h - Kafka producer with Avro serialisation via Schema Registry
//
// This class extends the plain KafkaProducer by:
//   1. Contacting the Confluent Schema Registry to obtain / register a schema.
//   2. Caching schema info locally to avoid repeated HTTP calls.
//   3. Serialising each message payload with Apache Avro binary encoding.
//   4. Prepending the Confluent wire-format framing (magic byte + schema ID).
//   5. Handing the fully-formed byte payload to the underlying KafkaProducer.
//
// Dependencies (via vcpkg):
//   - librdkafka         (vcpkg install librdkafka:x64-windows)
//   - curl               (vcpkg install curl:x64-windows)
//   - nlohmann-json      (vcpkg install nlohmann-json:x64-windows)
//   - avro-cpp           (vcpkg install avro-cpp:x64-windows)

#ifndef _KAFKA_AVRO_PRODUCER_H_
#define _KAFKA_AVRO_PRODUCER_H_

#include "KafkaProducer.h"
#include "SchemaRegistryClient.h"

#include <string>
#include <vector>
#include <memory>
#include <cstdint>

// A single message to be produced with Avro serialisation.
//
// The payload is supplied as a JSON object string.
// The JSON is parsed recursively and each value is converted to the correct
// Avro type (including nested records, arrays, maps, enums, and unions)
// based on the schema retrieved from the Schema Registry.
//
// Example jsonPayload (flat):   R"({"orderId":"001","amount":"99.90"})"
// Example jsonPayload (nested): R"({"id":"1","address":{"city":"Porto"}})"
//
// After a successful produce() call the result fields are populated:
//   resultPartition, resultOffset, delivered.
struct KafkaAvroJsonMessage
{
   // Plain string key by default.
   // If a key schema has been set via KafkaAvroProducer::setKeySchema(),
   // this must instead be a JSON object string matching that schema
   // (same convention as jsonPayload) — it will be Avro-serialised too.
   std::string                     key;
   std::string                     jsonPayload;  // JSON object matching the value schema (nested values allowed)
   int32_t                         partition = -1;  // -1 = auto-assign
   std::vector<KafkaMessageHeader> headers;

   // Populated after produce()
   int32_t  resultPartition = -1;
   int64_t  resultOffset    = -1;
   int64_t  timestamp = -1;  // ms since Unix epoch assigned by the broker
   bool     delivered       = false;
   int      errorCode       = 0;
};

// Forward declaration
class AvroSerializer;

// KafkaAvroProducer
//
// Orchestrates:
//   SchemaRegistryClient  →  AvroSerializer  →  KafkaProducer
//
// Typical usage:
//   KafkaAvroProducer producer;
//   producer.setBroker("localhost:9092");
//   producer.setTopic("orders");
//   producer.setSchemaRegistryUrl("http://localhost:8081");
//   producer.setSchema(R"({"type":"record","name":"Order",...})");
//
//   if (!producer.connect()) { ... }
//
//   KafkaAvroJsonMessage msg;
//   msg.key = "order-001";
//   msg.jsonPayload = R"({"orderId":"001","amount":"99.90"})";
//
//   std::vector<KafkaAvroJsonMessage> msgs = { msg };
//   if (!producer.produce(msgs)) { ... }
//   producer.disconnect();
class KafkaAvroProducer
{
public:
   KafkaAvroProducer();
   ~KafkaAvroProducer();

   // Not copyable
   KafkaAvroProducer(const KafkaAvroProducer &)            = delete;
   KafkaAvroProducer &operator=(const KafkaAvroProducer &) = delete;

   // Sets the Kafka broker address(es). e.g. "localhost:9092"
   void setBroker(const std::string &broker);

   // Sets the transactional producer ID.
   // Must be called before connect().
   // See KafkaProducer::setTransactionalId() for full documentation.
   void setTransactionalId(const std::string &transactionalId);

   // Delegates to the underlying KafkaProducer.
   // Only valid when a transactional ID has been set via setTransactionalId().

   // Begins a new transaction.
   // Must be called before produce() when operating in transactional mode.
   // Returns false on error — call getErrorMessage() for details.
   bool beginTransaction();

   // Commits the current transaction, flushing all staged messages to the broker.
   // Returns false on error — call getErrorMessage() for details.
   bool commitTransaction();

   // Aborts the current transaction, discarding all staged messages.
   // Returns false on error — call getErrorMessage() for details.
   bool abortTransaction();

   // Sets the Kafka topic to produce to.
   // Can also be called while connected: the following produce() calls use the
   // new topic, and the schemas are resolved again for its default subjects.
   // Returns false on error — call getErrorMessage() for details.
   bool setTopic(const std::string &topic);

   // Sets an individual librdkafka configuration property.
   void setKafkaProperty(const std::string &property, const std::string &value);

   // Sets the timeout in seconds used for Kafka flush/poll and HTTP calls.
   // Default: 10 seconds.
   void setTimeout(int timeoutSeconds);

   // Sets the base URL of the Schema Registry. e.g. "http://localhost:8081"
   // 'user'/'password' are optional HTTP Basic-Auth credentials — leave both
   // empty if the Schema Registry does not require authentication.
   void setSchemaRegistryUrl(const std::string &url, const std::string &user = "", const std::string &password = "");

   // Sets the subject name used to look up / register the schema.
   // Convention: "<topic>-value" (default if not called).
   // e.g. "orders-value"
   void setSubject(const std::string &subject);

   // Sets the local Avro schema (JSON string).
   // If the subject is not found in the Schema Registry, this schema
   // will be registered automatically on the first produce() call.
   // If left empty, the schema is fetched from the registry (it must exist).
   void setSchema(const std::string &schemaJson);

   // Forces the schema cache to be cleared, triggering a fresh registry
   // lookup on the next produce() call.
   void invalidateSchemaCache();

   // Key schema (optional).
   // By default, KafkaAvroJsonMessage::key is sent as a plain string.
   // Calling setKeySchema() switches to Avro-serialised keys: 'key' must then
   // be supplied as a JSON object string (same convention as jsonPayload),
   // and it is serialised with Confluent wire-format framing just like the value.

   // Sets the subject name used to look up / register the key schema.
   // Convention: "<topic>-key" (default if not called).
   // Calling this enables Avro-serialised keys (see setKeySchema()).
   void setKeySubject(const std::string &subject);

   // Sets the local Avro schema (JSON string) used to serialise message keys,
   // and enables Avro-serialised keys.
   // If the subject is not found in the Schema Registry, this schema will be
   // registered automatically on the first produce() call.
   // If left empty, the schema is fetched from the registry (it must exist).
   void setKeySchema(const std::string &schemaJson);

   // Forces the key schema cache to be cleared, triggering a fresh registry
   // lookup on the next produce() call. No-op if setKeySchema()/setKeySubject()
   // was never called.
   void invalidateKeySchemaCache();

   // Connects to the Kafka broker.
   // Does NOT contact the Schema Registry yet — that happens on the first
   // produce() call (lazy schema resolution).
   // Returns false on error — call getErrorMessage() for details.
   bool connect();

   // Disconnects from the broker and releases all resources.
   void disconnect();

   // Returns true if connected to the broker.
   bool isConnected() const;

   // Serialises each message with Avro (schema fetched / registered via
   // Schema Registry), then publishes the batch to Kafka.
   //
   // On success, each KafkaAvroJsonMessage has resultPartition, resultOffset
   // and delivered populated.
   //
   // Returns false on error — call getErrorMessage() for details.
   bool produce(std::vector<KafkaAvroJsonMessage> &messages);

   std::string getErrorMessage() const;

private:
   bool ensureSchema();
   bool resolveSchema(const std::string &subject, const std::string &schemaJson, SchemaInfo &outInfo);

   std::unique_ptr<KafkaProducer>        m_producer;
   std::unique_ptr<SchemaRegistryClient> m_schemaRegistry;
   std::unique_ptr<AvroSerializer>       m_serializer;

   std::string m_broker;
   std::string m_topic;
   std::string m_subject;          // defaults to "<topic>-value"
   std::string m_schemaJson;       // user-supplied schema (may be empty)
   int         m_timeoutSec = 10;

   SchemaInfo  m_schemaInfo;       // cached schema id + schema string
   bool        m_schemaResolved = false;

   bool        m_keySchemaEnabled = false; // set once setKeySchema()/setKeySubject() is called
   std::string m_keySubject;               // defaults to "<topic>-key"
   std::string m_keySchemaJson;            // user-supplied key schema (may be empty)
   SchemaInfo  m_keySchemaInfo;            // cached key schema id + schema string
   bool        m_keySchemaResolved = false;

   std::string m_errorMessage;
};

#endif // _KAFKA_AVRO_PRODUCER_H_