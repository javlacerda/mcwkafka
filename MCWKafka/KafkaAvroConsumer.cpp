// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Avro Consumer
// KafkaAvroConsumer.cpp - Kafka consumer with Avro deserialisation via Schema Registry

#include "KafkaAvroConsumer.h"
#include "KafkaConsumer.h"
#include "SchemaRegistryClient.h"
#include "AvroDeserializer.h"

// Constructor / Destructor
KafkaAvroConsumer::KafkaAvroConsumer()
   : m_consumer(std::make_unique<KafkaConsumer>())
   , m_schemaRegistry(nullptr)    // created when URL is set
   , m_deserializer(std::make_unique<AvroDeserializer>())
{
}

KafkaAvroConsumer::~KafkaAvroConsumer()
{
   disconnect();
}

// Kafka configuration
void KafkaAvroConsumer::setBroker(const std::string &broker)
{
   m_broker = broker;
   m_consumer->setBroker(broker);
}

void KafkaAvroConsumer::setTopic(const std::string &topic)
{
   m_topic = topic;
   m_consumer->setTopic(topic);
}

void KafkaAvroConsumer::setGroupId(const std::string &groupId)
{
   m_consumer->setGroupId(groupId);
}

void KafkaAvroConsumer::setClientId(const std::string &clientId)
{
   m_consumer->setClientId(clientId);
}

void KafkaAvroConsumer::setPartition(int32_t partition)
{
   m_consumer->setPartition(partition);
}

void KafkaAvroConsumer::setKafkaProperty(const std::string &property, const std::string &value)
{
   m_consumer->setProperty(property, value);
}

void KafkaAvroConsumer::setTimeout(int timeoutSeconds)
{
   m_timeoutSec = timeoutSeconds;
   m_consumer->setTimeout(timeoutSeconds);
   if (m_schemaRegistry)
      m_schemaRegistry->setTimeout(timeoutSeconds);
}

// Schema Registry configuration
void KafkaAvroConsumer::setSchemaRegistryUrl(const std::string &url, const std::string &user, const std::string &password)
{
   m_schemaRegistry = std::make_unique<SchemaRegistryClient>(url);
   m_schemaRegistry->setTimeout(m_timeoutSec);

   if (!user.empty()) {
      m_schemaRegistry->setCredentials(user, password);
   }
}

void KafkaAvroConsumer::invalidateSchemaCache()
{
   if (m_schemaRegistry)
      m_schemaRegistry->clearCache();
}

void KafkaAvroConsumer::setKeyAvroEnabled(bool enable)
{
   m_keyAvroEnabled = enable;
}

// Lifecycle
bool KafkaAvroConsumer::connect()
{
   m_errorMessage = "";

   if (!m_schemaRegistry) {
      m_errorMessage = "Schema Registry URL not set. Call setSchemaRegistryUrl() before connect().";
      return false;
   }

   if (!m_consumer->connect()) {
      m_errorMessage = m_consumer->getErrorMessage();
      return false;
   }

   return true;
}

void KafkaAvroConsumer::disconnect()
{
   if (m_consumer->isConnected()) {
      m_consumer->disconnect();
   }
}

bool KafkaAvroConsumer::isConnected() const
{
   return m_consumer->isConnected();
}

std::string KafkaAvroConsumer::getErrorMessage() const
{
   return m_errorMessage;
}

// Consume
bool KafkaAvroConsumer::consume(int maxMessages, int timeoutMs, std::vector<KafkaAvroConsumedMessage> &messages)
{
   m_errorMessage = "";

   if (!m_consumer->isConnected()) {
      m_errorMessage = "Not connected. Call connect() before consume().";
      return false;
   }

   // Poll raw messages from Kafka
   std::vector<KafkaConsumedMessage> rawMessages;
   const bool pollOk = m_consumer->consume(maxMessages, timeoutMs, rawMessages);

   if (!pollOk)
      m_errorMessage = m_consumer->getErrorMessage();

   messages.reserve(messages.size() + rawMessages.size());

   // Deserialize each message.
   // A message that fails is still returned, with 'error' set and an empty
   // payload, so one bad message never hides the rest of the batch.
   int         failCount = 0;
   std::string firstError;
   for (const auto &raw : rawMessages) {
      KafkaAvroConsumedMessage msg;
      msg.topic = raw.topic;
      msg.partition = raw.partition;
      msg.offset = raw.offset;
      msg.timestamp = raw.timestamp;
      msg.key = raw.key;
      msg.headers = raw.headers;

      // Convert string payload to bytes for framing + Avro parsing
      const std::vector<uint8_t> payloadBytes(raw.payload.begin(), raw.payload.end());

      // Parse Confluent framing → schema ID
      size_t avroOffset = 0;
      if (!AvroDeserializer::parseFraming(payloadBytes, msg.schemaId, avroOffset)) {
         msg.error = payloadBytes.size() < 5
            ? "Payload too short for Confluent framing (" + std::to_string(payloadBytes.size()) + " bytes)."
            : "Invalid Confluent magic byte in message at offset " + std::to_string(raw.offset) + ".";
         if (++failCount == 1) {
            firstError = msg.error;
         }
         messages.push_back(std::move(msg));
         continue;
      }

      // Fetch schema by ID from Schema Registry (cached after first call)
      SchemaInfo schemaInfo;
      if (!m_schemaRegistry->getSchemaById(msg.schemaId, schemaInfo)) {
         msg.error = "Schema Registry error for schema ID " + std::to_string(msg.schemaId) + ": " + m_schemaRegistry->getErrorMessage();
         if (++failCount == 1) {
            firstError = msg.error;
         }
         messages.push_back(std::move(msg));
         continue;
      }

      // Deserialize Avro binary -> JSON string
      int32_t parsedId = -1;
      if (!m_deserializer->deserialize(payloadBytes, schemaInfo.schemaStr, parsedId, msg.jsonPayload)) {
         msg.error = "Avro deserialization failed (schema ID " + std::to_string(msg.schemaId) + "): " + m_deserializer->getErrorMessage();
         if (++failCount == 1) {
            firstError = msg.error;
         }
         messages.push_back(std::move(msg));
         continue;
      }

      // Deserialize the key too, if enabled
      if (m_keyAvroEnabled) {
         const std::vector<uint8_t> keyBytes(raw.key.begin(), raw.key.end());

         size_t keyAvroOffset = 0;
         if (!AvroDeserializer::parseFraming(keyBytes, msg.keySchemaId, keyAvroOffset)) {
            msg.jsonPayload.clear();  // payload is only returned when the whole message decodes
            msg.error = keyBytes.size() < 5
               ? "Key too short for Confluent framing (" + std::to_string(keyBytes.size()) + " bytes)."
               : "Invalid Confluent magic byte in key of message at offset " + std::to_string(raw.offset) + ".";
            if (++failCount == 1) {
               firstError = msg.error;
            }
            messages.push_back(std::move(msg));
            continue;
         }

         SchemaInfo keySchemaInfo;
         if (!m_schemaRegistry->getSchemaById(msg.keySchemaId, keySchemaInfo)) {
            msg.jsonPayload.clear();
            msg.error = "Schema Registry error for key schema ID " + std::to_string(msg.keySchemaId) + ": " + m_schemaRegistry->getErrorMessage();
            if (++failCount == 1) {
               firstError = msg.error;
            }
            messages.push_back(std::move(msg));
            continue;
         }

         int32_t     parsedKeySchemaId = -1;
         std::string decodedKey;
         if (!m_deserializer->deserialize(keyBytes, keySchemaInfo.schemaStr, parsedKeySchemaId, decodedKey)) {
            msg.jsonPayload.clear();
            msg.error = "Avro key deserialization failed (schema ID " + std::to_string(msg.keySchemaId) + "): " + m_deserializer->getErrorMessage();
            if (++failCount == 1) {
               firstError = msg.error;
            }
            messages.push_back(std::move(msg));
            continue;
         }

         msg.key = decodedKey;
      }

      messages.push_back(std::move(msg));
   }

   if (failCount > 0) {
      const std::string summary = std::to_string(failCount) + " of " + std::to_string(rawMessages.size()) +
         " message(s) could not be deserialized. First failure: " + firstError;

      if (m_errorMessage.empty()) {
         m_errorMessage = summary;
      }
      else {
         m_errorMessage += "\n" + summary;
      }
   }

   return pollOk && (failCount == 0);
}

// Commit
bool KafkaAvroConsumer::commitSync(const std::vector<KafkaCommitOffset> &offsets)
{
   m_errorMessage = "";

   if (!m_consumer->commitSync(offsets)) {
      m_errorMessage = m_consumer->getErrorMessage();
      return false;
   }

   return true;
}
