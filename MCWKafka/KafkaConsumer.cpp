// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer
// KafkaConsumer.cpp - Implementation of the Kafka Consumer class

#include "KafkaConsumer.h"
#include "KafkaConnection.h"

#include <librdkafka/rdkafka.h>

#include <algorithm>
#include <chrono>

// Consumer errors that librdkafka recovers from on its own.
// They never fail consume(); polling simply continues until the deadline.
static bool isTransientConsumerError(rd_kafka_resp_err_t err)
{
   switch (err) {
   case RD_KAFKA_RESP_ERR__PARTITION_EOF:
   case RD_KAFKA_RESP_ERR__TIMED_OUT:
   case RD_KAFKA_RESP_ERR__TRANSPORT:
   case RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN:
      return true;
   default:
      return false;
   }
}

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

   // Subscribing does not contact the broker; verify it is reachable within
   // the configured timeout so connect() fails when it is not.
   // Done before rd_kafka_poll_set_consumer(), so that rd_kafka_poll() can still
   // serve the error/log callbacks that explain a failure.
   const rd_kafka_metadata_t *metadata = nullptr;
   rd_kafka_resp_err_t mdErr = rd_kafka_metadata(m_kafka, 0 /*only known topics*/, nullptr, &metadata, m_timeoutSec * 1000);

   if (mdErr != RD_KAFKA_RESP_ERR_NO_ERROR) {
      m_errorMessage = "Could not reach the Kafka broker within " + std::to_string(m_timeoutSec) + " second(s): " + std::string(rd_kafka_err2str(mdErr));
      rd_kafka_poll(m_kafka, 0);
      appendClientErrors();  // before destroyHandle(), which discards them
      destroyHandle();
      return false;
   }

   rd_kafka_metadata_destroy(metadata);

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
   clearClientErrors();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before consume().";
      return false;
   }

   if (checkFatalError()) {
      return false;
   }

   if (maxMessages <= 0) {
      return true;
   }

   messages.reserve(messages.size() + static_cast<size_t>(maxMessages));

   // timeoutMs bounds the whole call, not each individual poll
   using Clock = std::chrono::steady_clock;
   // (std::max) in parentheses: <windows.h>, pulled in by rdkafka.h, may define a max() macro
   const Clock::time_point deadline = Clock::now() + std::chrono::milliseconds((std::max)(timeoutMs, 0));

   // Every message returned by rd_kafka_consumer_poll() is kept in 'messages',
   // even when an error ends the call: its offset may already be committed
   // (auto-commit), so discarding it would lose it.
   int received = 0;

   while (received < maxMessages) {
      const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
      rd_kafka_message_t *rkmsg = rd_kafka_consumer_poll(m_kafka, static_cast<int>((std::max<long long>)(remaining, 0)));
      if (!rkmsg) {
         break; // deadline reached
      }

      const rd_kafka_resp_err_t err = rkmsg->err;

      if (err == RD_KAFKA_RESP_ERR_NO_ERROR) {
         messages.push_back(buildMessage(rkmsg));
         ++received;
      }
      else if (!isTransientConsumerError(err)) {
         m_errorMessage = "Consumer error";
         if (rkmsg->rkt) {
            m_errorMessage += " (" + std::string(rd_kafka_topic_name(rkmsg->rkt)) + " [" + std::to_string(rkmsg->partition) + "])";
         }
         m_errorMessage += ": " + std::string(rd_kafka_message_errstr(rkmsg));

         if (received > 0) {
            m_errorMessage += "\n" + std::to_string(received) + " message(s) received before the error are included in the result.";
         }

         rd_kafka_message_destroy(rkmsg);
         appendClientErrors();
         return false;
      }

      rd_kafka_message_destroy(rkmsg);
   }

   if (checkFatalError()) {
      return false;
   }

   return true;
}

bool KafkaConsumer_impl::commitSync(const std::vector<KafkaCommitOffset> &offsets)
{
   m_errorMessage = "";
   clearClientErrors();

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
      appendClientErrors();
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
