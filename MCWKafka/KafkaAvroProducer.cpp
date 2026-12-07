// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// KafkaAvroProducer.cpp - Kafka producer with Avro serialisation via Schema Registry

#include "KafkaAvroProducer.h"
#include "AvroSerializer.h"

// Constructor / Destructor
KafkaAvroProducer::KafkaAvroProducer()
   : m_producer(std::make_unique<KafkaProducer>())
   , m_schemaRegistry(nullptr)      // created lazily when URL is set
   , m_serializer(std::make_unique<AvroSerializer>())
{
}

KafkaAvroProducer::~KafkaAvroProducer()
{
   disconnect();
}

// Kafka configuration
void KafkaAvroProducer::setBroker(const std::string &broker)
{
   m_broker = broker;
   m_producer->setBroker(broker);
}

bool KafkaAvroProducer::setTopic(const std::string &topic)
{
   m_errorMessage = "";

   if (!m_producer->setTopic(topic)) {
      m_errorMessage = m_producer->getErrorMessage();
      return false;
   }

   m_topic = topic;

   // The default subjects ("<topic>-value" / "<topic>-key") depend on the topic
   m_schemaResolved = false;
   m_keySchemaResolved = false;
   return true;
}

void KafkaAvroProducer::setKafkaProperty(const std::string &property, const std::string &value)
{
   m_producer->setProperty(property, value);
}

void KafkaAvroProducer::setTimeout(int timeoutSeconds)
{
   m_timeoutSec = timeoutSeconds;
   m_producer->setTimeout(timeoutSeconds);
   if (m_schemaRegistry)
      m_schemaRegistry->setTimeout(timeoutSeconds);
}

// Schema Registry configuration
void KafkaAvroProducer::setSchemaRegistryUrl(const std::string &url, const std::string &user, const std::string &password)
{
   m_schemaRegistry = std::make_unique<SchemaRegistryClient>(url);
   m_schemaRegistry->setTimeout(m_timeoutSec);

   if (!user.empty()) {
      m_schemaRegistry->setCredentials(user, password);
   }

   // Schema IDs belong to the registry they came from
   m_schemaResolved = false;
   m_keySchemaResolved = false;
}

void KafkaAvroProducer::setSubject(const std::string &subject)
{
   m_subject = subject;
   m_schemaResolved = false;  // force re-resolution with new subject
}

void KafkaAvroProducer::setSchema(const std::string &schemaJson)
{
   m_schemaJson = schemaJson;
   m_schemaResolved = false;  // schema changed — force re-resolution
}

void KafkaAvroProducer::setTransactionalId(const std::string &transactionalId)
{
   m_producer->setTransactionalId(transactionalId);
}

void KafkaAvroProducer::invalidateSchemaCache()
{
   m_schemaResolved = false;
   if (m_schemaRegistry) {
      const std::string subject = m_subject.empty() ? (m_topic + "-value") : m_subject;
      m_schemaRegistry->invalidateCache(subject);
   }
}

void KafkaAvroProducer::setKeySubject(const std::string &subject)
{
   m_keySubject = subject;
   m_keySchemaEnabled = true;
   m_keySchemaResolved = false;  // force re-resolution with new subject
}

void KafkaAvroProducer::setKeySchema(const std::string &schemaJson)
{
   m_keySchemaJson = schemaJson;
   m_keySchemaEnabled = true;
   m_keySchemaResolved = false;  // schema changed — force re-resolution
}

void KafkaAvroProducer::invalidateKeySchemaCache()
{
   m_keySchemaResolved = false;
   if (m_schemaRegistry && m_keySchemaEnabled) {
      const std::string subject = m_keySubject.empty() ? (m_topic + "-key") : m_keySubject;
      m_schemaRegistry->invalidateCache(subject);
   }
}

// Lifecycle
bool KafkaAvroProducer::connect()
{
   m_errorMessage = "";

   if (!m_schemaRegistry) {
      m_errorMessage = "Schema Registry URL not set. Call setSchemaRegistryUrl() before connect().";
      return false;
   }

   if (!m_producer->connect()) {
      m_errorMessage = m_producer->getErrorMessage();
      return false;
   }
   return true;
}

void KafkaAvroProducer::disconnect()
{
   m_producer->disconnect();
}

bool KafkaAvroProducer::isConnected() const
{
   return m_producer->isConnected();
}

std::string KafkaAvroProducer::getErrorMessage() const
{
   return m_errorMessage;
}

// Private: resolve a schema (value or key) against the Schema Registry
bool KafkaAvroProducer::resolveSchema(const std::string &subject, const std::string &schemaJson, SchemaInfo &outInfo)
{
   if (!m_schemaRegistry) {
      m_errorMessage = "Schema Registry not configured.";
      return false;
   }

   if (!m_schemaRegistry->getOrRegisterSchema(subject, schemaJson, outInfo)) {
      m_errorMessage = "Schema Registry error: " + m_schemaRegistry->getErrorMessage();
      return false;
   }

   return true;
}

// Private: resolve value schema, and key schema if enabled (lazy — called on first produce)
bool KafkaAvroProducer::ensureSchema()
{
   if (!m_schemaResolved) {
      // Default subject convention: "<topic>-value"
      const std::string subject = m_subject.empty() ? (m_topic + "-value") : m_subject;

      if (!resolveSchema(subject, m_schemaJson, m_schemaInfo)) {
         return false;
      }

      m_schemaResolved = true;
   }

   if (m_keySchemaEnabled && !m_keySchemaResolved) {
      // Default subject convention: "<topic>-key"
      const std::string subject = m_keySubject.empty() ? (m_topic + "-key") : m_keySubject;

      if (!resolveSchema(subject, m_keySchemaJson, m_keySchemaInfo)) {
         return false;
      }

      m_keySchemaResolved = true;
   }

   return true;
}

// Produce
bool KafkaAvroProducer::produce(std::vector<KafkaAvroJsonMessage> &messages)
{
   m_errorMessage = "";

   if (!m_producer->isConnected()) {
      m_errorMessage = "Not connected. Call connect() before produce().";
      return false;
   }

   if (messages.empty()) {
      return true;
   }

   // Ensure schema is resolved (lazy, cached)
   if (!ensureSchema()) {
      return false;
   }

   // Serialise each JSON payload -> Avro binary with Confluent framing
   std::vector<KafkaMessage> kafkaMessages;
   kafkaMessages.reserve(messages.size());

   for (size_t i = 0; i < messages.size(); ++i) {
      const KafkaAvroJsonMessage &src = messages[i];

      std::vector<uint8_t> payload;

      if (!m_serializer->serializeJson(m_schemaInfo.schemaStr, m_schemaInfo.schemaId, src.jsonPayload, payload)) {
         m_errorMessage = "Serialisation error for message " + std::to_string(i) + ": " + m_serializer->getErrorMessage();
         return false;
      }

      KafkaMessage km;

      if (m_keySchemaEnabled) {
         std::vector<uint8_t> keyPayload;

         if (!m_serializer->serializeJson(m_keySchemaInfo.schemaStr, m_keySchemaInfo.schemaId, src.key, keyPayload)) {
            m_errorMessage = "Key serialisation error for message " + std::to_string(i) + ": " + m_serializer->getErrorMessage();
            return false;
         }

         km.key = std::string(reinterpret_cast<const char *>(keyPayload.data()), keyPayload.size());
      }
      else {
         km.key = src.key;
      }

      km.payload = std::string(reinterpret_cast<const char *>(payload.data()), payload.size());
      km.partition = src.partition;
      km.headers = src.headers;

      kafkaMessages.push_back(std::move(km));
   }

   // Produce via the underlying KafkaProducer
   if (!m_producer->produce(kafkaMessages)) {
      m_errorMessage = "Kafka produce error: " + m_producer->getErrorMessage();
      return false;
   }

   // Copy delivery results back to the caller's structs
   for (size_t i = 0; i < messages.size(); ++i) {
      messages[i].resultPartition = kafkaMessages[i].resultPartition;
      messages[i].resultOffset = kafkaMessages[i].resultOffset;
      messages[i].timestamp = kafkaMessages[i].timestamp;
      messages[i].delivered = kafkaMessages[i].delivered;
      messages[i].errorCode = kafkaMessages[i].errorCode;
   }

   return true;
}

//  Transactional API — delegates to the underlying KafkaProducer
bool KafkaAvroProducer::beginTransaction()
{
   if (!m_producer->beginTransaction()) {
      m_errorMessage = m_producer->getErrorMessage();
      return false;
   }
   return true;
}

bool KafkaAvroProducer::commitTransaction()
{
   if (!m_producer->commitTransaction()) {
      m_errorMessage = m_producer->getErrorMessage();
      return false;
   }
   return true;
}

bool KafkaAvroProducer::abortTransaction()
{
   if (!m_producer->abortTransaction()) {
      m_errorMessage = m_producer->getErrorMessage();
      return false;
   }
   return true;
}