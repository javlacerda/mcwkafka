// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer
// KafkaConsumer.cpp - Implementation of the Kafka Consumer class

#include "Utils.h"
#include "KafkaConsumer.h"
#include "KafkaConnection.h"

#include <librdkafka/rdkafka.h>

class KafkaConsumer_impl : public KafkaConnection
{
public:
   KafkaConsumer_impl();
   ~KafkaConsumer_impl() override;

   void setTopic(const std::string &topic);
   void setGroupId(const std::string &groupId);
   void setClientId(const std::string &clientId);
   void setPartition(int32_t partition);

   bool connect();
   void disconnect();

   bool consume(int maxMessages, int timeoutMs, std::vector<KafkaConsumedMessage> &messages);
   bool commitSync(const std::vector<KafkaCommitOffset> &offsets);

private:
   KafkaConsumedMessage buildMessage(const rd_kafka_message_t *rkmsg) const;

   std::string m_topicName;
   std::string m_groupId;
   std::string m_clientId;
   int32_t     m_partition = -1;
};

KafkaConsumer_impl::KafkaConsumer_impl() : KafkaConnection("KafkaConsumer")
{
}

KafkaConsumer_impl::~KafkaConsumer_impl()
{
   disconnect();
}

void KafkaConsumer_impl::setTopic(const std::string &topic)
{
   m_topicName = topic;
}

void KafkaConsumer_impl::setGroupId(const std::string &groupId)
{
   m_groupId = groupId;
}

void KafkaConsumer_impl::setClientId(const std::string &clientId)
{
   m_clientId = clientId;
}

void KafkaConsumer_impl::setPartition(int32_t partition)
{
   m_partition = partition;
}

bool KafkaConsumer_impl::connect()
{
   m_errorMessage = "";

   if (m_connected) {
      return true;
   }

   if (!initConfig()) {
      return false;
   }

   // Apply base properties: bootstrap.servers + user-supplied properties
   if (!applyProperties()) {
      return false;
   }

   // Apply consumer-specific properties directly on m_conf
   char errBuf[512];

   if (!m_groupId.empty()) {
      if (rd_kafka_conf_set(m_conf, "group.id", m_groupId.c_str(), errBuf, sizeof(errBuf)) != RD_KAFKA_CONF_OK) {
         m_errorMessage = "Error setting 'group.id': " + std::string(errBuf);
         return false;
      }
   }

   if (!m_clientId.empty()) {
      if (rd_kafka_conf_set(m_conf, "client.id", m_clientId.c_str(), errBuf, sizeof(errBuf)) != RD_KAFKA_CONF_OK) {
         m_errorMessage = "Error setting 'client.id': " + std::string(errBuf);
         return false;
      }
   }

   // Validate mandatory settings
   if (!validateBroker()) {
      return false;
   }

   if (m_topicName.empty()) {
      m_errorMessage = "Topic name is mandatory. Call setTopic() before connect().";
      return false;
   }

   const bool subscribeMode = (m_partition < 0); 

   if (subscribeMode && m_groupId.empty()) {
      m_errorMessage = "Group ID is mandatory in subscribe mode. Call setGroupId() before connect(), or call setPartition() to use assign mode.";
      return false;
   }

   // Create the consumer handle
   if (!createHandle(RD_KAFKA_CONSUMER)) {
      return false;
   }

   // Redirect the main queue to the consumer queue so rd_kafka_consumer_poll() works
   rd_kafka_poll_set_consumer(m_kafka);

   rd_kafka_topic_partition_list_t *partList = rd_kafka_topic_partition_list_new(1);

   rd_kafka_topic_partition_list_add(partList, m_topicName.c_str(), subscribeMode ? RD_KAFKA_PARTITION_UA : m_partition);

   rd_kafka_resp_err_t err;

   if (subscribeMode) {
      err = rd_kafka_subscribe(m_kafka, partList);
   }
   else {
      err = rd_kafka_assign(m_kafka, partList);
   }

   rd_kafka_topic_partition_list_destroy(partList);

   if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      const std::string action = subscribeMode ? "subscribe to" : "assign partition for";

      m_errorMessage = "Failed to " + action + " topic '" + m_topicName + "': " + std::string(rd_kafka_err2str(err));
      rd_kafka_consumer_close(m_kafka);
      destroyHandle();
      return false;
   }

   m_connected = true;
   return true;
}

// Disconnects from the broker
void KafkaConsumer_impl::disconnect()
{
   if (!m_connected) {
      return;
   }

   if (m_kafka) { // Commits pending offsets if auto-commit is enabled
      rd_kafka_consumer_close(m_kafka);
   }

   destroyHandle();

   m_connected = false;
}

// Converts a librdkafka message to KafkaConsumedMessage.
// The caller retains ownership of rkmsg.
KafkaConsumedMessage KafkaConsumer_impl::buildMessage(const rd_kafka_message_t *rkmsg) const
{
   KafkaConsumedMessage msg;

   msg.topic     = rd_kafka_topic_name(rkmsg->rkt);
   msg.partition = rkmsg->partition;
   msg.offset    = static_cast<int64_t>(rkmsg->offset);

   // Timestamp
   rd_kafka_timestamp_type_t tsType;
   int64_t ts = rd_kafka_message_timestamp(rkmsg, &tsType);

   if (tsType != RD_KAFKA_TIMESTAMP_NOT_AVAILABLE) {
      msg.timestamp = ts;
   }

   // Key
   if (rkmsg->key && rkmsg->key_len > 0) {
      msg.key.assign(static_cast<const char *>(rkmsg->key), rkmsg->key_len);
   }

   // Payload
   if (rkmsg->payload && rkmsg->len > 0) {
      msg.payload.assign(static_cast<const char *>(rkmsg->payload), rkmsg->len);
   }

   // Headers
   rd_kafka_headers_t *hdrs = nullptr;

   if (rd_kafka_message_headers(rkmsg, &hdrs) == RD_KAFKA_RESP_ERR_NO_ERROR && hdrs) {
      const char  *hdrName  = nullptr;
      const void  *hdrValue = nullptr;
      size_t       hdrSize  = 0;

      for (size_t i = 0; rd_kafka_header_get_all(hdrs, i, &hdrName, &hdrValue, &hdrSize) == RD_KAFKA_RESP_ERR_NO_ERROR; ++i) {
         KafkaMessageHeader h;

         if (hdrName) {
            h.name = hdrName;
         }

         if (hdrValue && hdrSize > 0) {
            h.value.assign(static_cast<const char *>(hdrValue), hdrSize);
         }

         msg.headers.push_back(std::move(h));
      }
   }

   return msg;
}

// Consumes up to maxMessages
bool KafkaConsumer_impl::consume(int maxMessages, int timeoutMs, std::vector<KafkaConsumedMessage> &messages)
{
   m_errorMessage = "";

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before consume().";
      return false;
   }

   messages.reserve(messages.size() + static_cast<size_t>(maxMessages));

   while (static_cast<int>(messages.size()) < maxMessages) {
      rd_kafka_message_t *rkmsg = rd_kafka_consumer_poll(m_kafka, timeoutMs);
      if (!rkmsg) {
         return m_errorMessage.empty(); // No error message means timeout and no message to consume, which is not an error.
      }

      if (rkmsg->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
         messages.push_back(buildMessage(rkmsg));
      }
      else if (rkmsg->err == RD_KAFKA_RESP_ERR__PARTITION_EOF || rkmsg->err == RD_KAFKA_RESP_ERR__TIMED_OUT) { // Non-fatal: end of partition or inner timeout — stop polling
         rd_kafka_message_destroy(rkmsg);
         return true;
      }
      else {
         if (m_errorMessage.empty()) {
            m_errorMessage = "Consumer error: " + std::string(rd_kafka_message_errstr(rkmsg));
         }
         else {
            m_errorMessage = "Consumer error: " + std::string(rd_kafka_message_errstr(rkmsg)) + "\n" + m_errorMessage;
         }
         rd_kafka_message_destroy(rkmsg);
         return false;
      }

      rd_kafka_message_destroy(rkmsg);
   }

   return true;
}

bool KafkaConsumer_impl::commitSync(const std::vector<KafkaCommitOffset> &offsets)
{
   m_errorMessage = "";

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before commitSync().";
      return false;
   }

   if (offsets.empty()) {
      return true;
   }

   // Build a partition list from the caller-supplied offsets
   rd_kafka_topic_partition_list_t *partList = rd_kafka_topic_partition_list_new(static_cast<int>(offsets.size()));

   for (const auto &co : offsets) {
      rd_kafka_topic_partition_t *tp = rd_kafka_topic_partition_list_add(partList, co.topic.c_str(), co.partition);
      tp->offset = co.offset + 1;
   }

   rd_kafka_resp_err_t err = rd_kafka_commit(m_kafka, partList, 0 /*sync*/);

   rd_kafka_topic_partition_list_destroy(partList);

   if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      m_errorMessage = "Commit error: " + std::string(rd_kafka_err2str(err));
      return false;
   }

   return true;
}

// KafkaConsumer — thin public wrapper (Pimpl)
KafkaConsumer::KafkaConsumer() : m_pImpl(std::make_unique<KafkaConsumer_impl>())
{
}

KafkaConsumer::~KafkaConsumer() = default;

void KafkaConsumer::setBroker(const std::string &b)
{
   m_pImpl->setBroker(b);
}

void KafkaConsumer::setTopic(const std::string &t)
{
   m_pImpl->setTopic(t);
}

void KafkaConsumer::setGroupId(const std::string &g)
{
   m_pImpl->setGroupId(g);
}

void KafkaConsumer::setClientId(const std::string &g)
{
   m_pImpl->setClientId(g);
}

void KafkaConsumer::setProperty(const std::string &p, const std::string &v)
{
   m_pImpl->setProperty(p, v);
}

void KafkaConsumer::setTimeout(int t)
{
   m_pImpl->setTimeout(t);
}

void KafkaConsumer::setPartition(int p)
{
   m_pImpl->setPartition(p);
}

bool KafkaConsumer::connect()
{
   return m_pImpl->connect();
}

void KafkaConsumer::disconnect()
{
   m_pImpl->disconnect();
}

bool KafkaConsumer::isConnected() const
{
   return m_pImpl->isConnected();
}

bool KafkaConsumer::commitSync(const std::vector<KafkaCommitOffset> &offsets)
{
   return m_pImpl->commitSync(offsets);
}

std::string KafkaConsumer::getErrorMessage() const
{
   return m_pImpl->getErrorMessage();
}

bool KafkaConsumer::consume(int maxMessages, int timeoutMs, std::vector<KafkaConsumedMessage> &messages)
{
   return m_pImpl->consume(maxMessages, timeoutMs, messages);
}
