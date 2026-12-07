// Prozis.Tech, S. A. 2026
// MCWKafka - Kafka Broker Utilities
// KafkaUtils.cpp - Implementation of KafkaUtils

#include "KafkaUtils.h"
#include "KafkaConnection.h"

#include <librdkafka/rdkafka.h>

#include <algorithm>

class KafkaUtils_impl : public KafkaConnection
{
public:
   KafkaUtils_impl();
   ~KafkaUtils_impl() override;

   void setIncludeInternalTopics(bool include);

   bool connect();
   void disconnect();

   bool getTopics(std::vector<std::string> &topics);

private:
   bool m_includeInternalTopics = false;
};

KafkaUtils_impl::KafkaUtils_impl() : KafkaConnection("KafkaUtils")
{
}

KafkaUtils_impl::~KafkaUtils_impl()
{
   disconnect();
}

void KafkaUtils_impl::setIncludeInternalTopics(bool include)
{
   m_includeInternalTopics = include;
}

bool KafkaUtils_impl::connect()
{
   m_errorMessage = "";

   if (m_connected) {
      return true;
   }

   if (!initConfig()) {
      return false;
   }

   if (!applyProperties()) {
      return false;
   }

   if (!validateBroker()) {
      return false;
   }

   // A producer handle is sufficient for metadata queries
   if (!createHandle(RD_KAFKA_PRODUCER)) {
      return false;
   }

   m_connected = true;
   return true;
}

void KafkaUtils_impl::disconnect()
{
   if (!m_connected) {
      return;
   }

   if (m_kafka) {
      rd_kafka_flush(m_kafka, m_timeoutSec * 1000);
   }

   destroyHandle();
   m_connected = false;
}

// Returns a list with the topics of the broker
bool KafkaUtils_impl::getTopics(std::vector<std::string> &topics)
{
   m_errorMessage = "";
   clearClientErrors();
   topics.clear();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before getTopics().";
      return false;
   }

   if (checkFatalError()) {
      return false;
   }

   // Serve (and discard) callbacks queued since the previous operation, so
   // that only the errors raised by this request are reported
   rd_kafka_poll(m_kafka, 0);
   clearClientErrors();

   const rd_kafka_metadata_t *metadata = nullptr;

   rd_kafka_resp_err_t err = rd_kafka_metadata(
      m_kafka,
      1,        // all_topics
      nullptr,  // only_rkt (all)
      &metadata,
      m_timeoutSec * 1000);

   if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      m_errorMessage = "Metadata request failed: " + std::string(rd_kafka_err2str(err));

      // The underlying cause (connection refused, SSL/SASL failure, unknown host...)
      // is reported through the error callback, which is only served by rd_kafka_poll()
      rd_kafka_poll(m_kafka, 0);
      appendClientErrors();
      return false;
   }

   for (int i = 0; i < metadata->topic_cnt; ++i) {
      const char *topicName = metadata->topics[i].topic;

      if (metadata->topics[i].err != RD_KAFKA_RESP_ERR_NO_ERROR) {
         continue;
      }

      // Exclude internal topics (prefix "__") unless explicitly requested
      const bool isInternal = (topicName[0] == '_' && topicName[1] == '_');

      if (isInternal && !m_includeInternalTopics) {
         continue;
      }

      topics.push_back(topicName);
   }

   rd_kafka_metadata_destroy(metadata);
   std::sort(topics.begin(), topics.end());
   return true;
}

// KafkaUtils - thin public wrapper (Pimpl)
KafkaUtils::KafkaUtils() : m_pImpl(std::make_unique<KafkaUtils_impl>())
{
}

KafkaUtils::~KafkaUtils() = default;

void KafkaUtils::setBroker(const std::string &broker)
{
   m_pImpl->setBroker(broker);
}

void KafkaUtils::setProperty(const std::string &property, const std::string &value)
{
   m_pImpl->setProperty(property, value);
}

void KafkaUtils::setTimeout(int timeoutSeconds)
{
   m_pImpl->setTimeout(timeoutSeconds);
}

void KafkaUtils::setIncludeInternalTopics(bool include)
{
   m_pImpl->setIncludeInternalTopics(include);
}

bool KafkaUtils::connect()
{
   return m_pImpl->connect();
}

void KafkaUtils::disconnect()
{
   m_pImpl->disconnect();
}

bool KafkaUtils::isConnected() const
{
   return m_pImpl->isConnected();
}

bool KafkaUtils::getTopics(std::vector<std::string> &topics)
{
   return m_pImpl->getTopics(topics);
}

std::string KafkaUtils::getErrorMessage() const
{
   return m_pImpl->getErrorMessage();
}
