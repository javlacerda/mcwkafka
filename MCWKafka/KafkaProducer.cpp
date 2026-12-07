// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer
// KafkaProducer.cpp - Implementation of the Kafka Producer class

#include "KafkaProducer.h"
#include "KafkaConnection.h"

#include <librdkafka/rdkafka.h>

#include <algorithm>

// Delivery-report callback
// Called by librdkafka for every message after it has been acknowledged
// (or has failed) by the broker.
static void dr_msg_cb(rd_kafka_t * /*rk*/, const rd_kafka_message_t *rkmessage, void * /*opaque*/)
{
   if (rkmessage->_private == nullptr) {
      return;
   }

   KafkaMessage *msg = reinterpret_cast<KafkaMessage *>(rkmessage->_private);
   msg->errorCode = static_cast<int>(rkmessage->err);
   msg->delivered = (rkmessage->err == RD_KAFKA_RESP_ERR_NO_ERROR);
   msg->resultPartition = rkmessage->partition;
   msg->resultOffset = rkmessage->offset;

   rd_kafka_timestamp_type_t tsType = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
   const int64_t ts = rd_kafka_message_timestamp(rkmessage, &tsType);
   msg->timestamp = (tsType != RD_KAFKA_TIMESTAMP_NOT_AVAILABLE) ? ts : -1;
}

class KafkaProducer_impl : public KafkaConnection
{
public:
   KafkaProducer_impl();
   ~KafkaProducer_impl() override;

   bool setTopic(const std::string &topic);
   void setTransactionalId(const std::string &transactionalId);

   bool connect();
   void disconnect();

   bool produce(std::vector<KafkaMessage> &messages);
   bool beginTransaction();
   bool commitTransaction();
   bool abortTransaction();

protected:
   void registerCallbacks(rd_kafka_conf_t *conf) override;

private:
   bool createHeaders(const std::vector<KafkaMessageHeader> &headers, rd_kafka_headers_t **kafkaHeaders);
   bool createTopicHandle();
   void purgePendingMessages();
   void setTransactionError(const std::string &operation, rd_kafka_error_t *err);
   void discardStaleCallbacks();

   std::string       m_topicName;
   rd_kafka_topic_t *m_topic = nullptr;
   bool              m_transactional = false;
};

KafkaProducer_impl::KafkaProducer_impl() : KafkaConnection("KafkaProducer")
{
}

KafkaProducer_impl::~KafkaProducer_impl()
{
   disconnect();
}

// Sets the topic name. While connected, the topic handle is replaced at once,
// so the following produce() calls use the new topic.
bool KafkaProducer_impl::setTopic(const std::string &topic)
{
   m_errorMessage = "";

   if (!m_connected) {
      m_topicName = topic;
      return true;
   }

   if (topic.empty()) {
      m_errorMessage = "Topic name cannot be empty.";
      return false;
   }

   const std::string previousTopic = m_topicName;
   m_topicName = topic;

   if (!createTopicHandle()) {
      m_topicName = previousTopic;
      return false;
   }

   return true;
}

// Creates the topic handle for m_topicName, replacing the current one (if any).
bool KafkaProducer_impl::createTopicHandle()
{
   rd_kafka_topic_conf_t *topicConf = rd_kafka_topic_conf_new();

   if (!topicConf) {
      m_errorMessage = "Failed to allocate topic configuration object.";
      return false;
   }

   // topicConf is freed by rd_kafka_topic_new(), even on failure
   rd_kafka_topic_t *topic = rd_kafka_topic_new(m_kafka, m_topicName.c_str(), topicConf);
   if (!topic) {
      m_errorMessage = "Failed to create topic handle for '" + m_topicName + "': " + std::string(rd_kafka_err2str(rd_kafka_last_error()));
      return false;
   }

   if (m_topic) {
      rd_kafka_topic_destroy(m_topic);
   }

   m_topic = topic;
   return true;
}

void KafkaProducer_impl::setTransactionalId(const std::string &transactionalId)
{
   m_properties["transactional.id"] = transactionalId;
   m_transactional = true;
}

// Registers the delivery-report callback so every produced message gets
// a delivery confirmation with its final partition and offset.
void KafkaProducer_impl::registerCallbacks(rd_kafka_conf_t *conf)
{
   rd_kafka_conf_set_dr_msg_cb(conf, dr_msg_cb);
}

bool KafkaProducer_impl::connect()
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

   // Validate mandatory settings
   if (!validateBroker()) {
      return false;
   }

   if (m_topicName.empty()) {
      m_errorMessage = "Topic name is mandatory. Call setTopic() before connect().";
      return false;
   }

   // Create the producer handle
   if (!createHandle(RD_KAFKA_PRODUCER)) {
      return false;
   }

   // Create the topic handle
   if (!createTopicHandle()) {
      destroyHandle();
      return false;
   }

   // Initialise the transaction subsystem if a transactional.id was set.
   // Must be called after rd_kafka_new() and before any transaction.
   if (m_transactional) {
      rd_kafka_error_t *err = rd_kafka_init_transactions(m_kafka, m_timeoutSec * 1000);
      if (err) {
         setTransactionError("initTransactions", err);  // before destroyHandle(), which discards the client errors
         rd_kafka_topic_destroy(m_topic);
         m_topic = nullptr;
         destroyHandle();
         return false;
      }
   }

   m_connected = true;
   return true;
}

void KafkaProducer_impl::disconnect()
{
   if (!m_connected) {
      return;
   }

   // Flush pending messages before tearing down
   if (m_kafka) {
      rd_kafka_flush(m_kafka, m_timeoutSec * 1000);
   }

   if (m_topic) {
      rd_kafka_topic_destroy(m_topic);
      m_topic = nullptr;
   }

   destroyHandle();
   m_connected = false;
}

bool KafkaProducer_impl::beginTransaction()
{
   m_errorMessage = "";
   clearClientErrors();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before beginTransaction().";
      return false;
   }

   if (!m_transactional) {
      m_errorMessage = "beginTransaction() requires a transactional ID. Call setTransactionalId() before connect().";
      return false;
   }

   discardStaleCallbacks();

   if (checkFatalError()) {
      return false;
   }

   rd_kafka_error_t *err = rd_kafka_begin_transaction(m_kafka);
   if (err) {
      setTransactionError("beginTransaction", err);
      return false;
   }

   return true;
}

bool KafkaProducer_impl::commitTransaction()
{
   m_errorMessage = "";
   clearClientErrors();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before commitTransaction().";
      return false;
   }

   discardStaleCallbacks();

   if (checkFatalError()) {
      return false;
   }

   rd_kafka_error_t *err = rd_kafka_commit_transaction(m_kafka, m_timeoutSec * 1000);
   if (err) {
      setTransactionError("commitTransaction", err);
      return false;
   }

   return true;
}

bool KafkaProducer_impl::abortTransaction()
{
   m_errorMessage = "";
   clearClientErrors();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before abortTransaction().";
      return false;
   }

   discardStaleCallbacks();

   if (checkFatalError()) {
      return false;
   }

   rd_kafka_error_t *err = rd_kafka_abort_transaction(m_kafka, m_timeoutSec * 1000);
   if (err) {
      setTransactionError("abortTransaction", err);
      return false;
   }

   return true;
}

// Sets m_errorMessage for a failed transactional call, saying what the caller
// must do next, and appends the client errors that explain it. Destroys 'err'.
void KafkaProducer_impl::setTransactionError(const std::string &operation, rd_kafka_error_t *err)
{
   m_errorMessage = operation + " failed: " + std::string(rd_kafka_error_string(err));

   if (rd_kafka_error_is_fatal(err)) {
      m_errorMessage += "\nThe error is fatal: call disconnect() and connect() to recreate the producer.";
   }
   else if (rd_kafka_error_txn_requires_abort(err)) {
      m_errorMessage += "\nThe transaction must be aborted: call abortTransaction().";
   }
   else if (rd_kafka_error_is_retriable(err)) {
      m_errorMessage += "\nThe operation can be retried.";
   }

   rd_kafka_error_destroy(err);

   // Serve the error/log callbacks queued during the call
   rd_kafka_poll(m_kafka, 0);
   appendClientErrors();
}

// Serves (and discards) the callbacks queued since the previous operation, so
// that only the errors raised by the current one are reported.
void KafkaProducer_impl::discardStaleCallbacks()
{
   rd_kafka_poll(m_kafka, 0);
   clearClientErrors();
}

// Builds a rd_kafka_headers_t list from the supplied vector.
// Returns true and sets *kafkaHeaders (nullptr if headers is empty).
bool KafkaProducer_impl::createHeaders(const std::vector<KafkaMessageHeader> &headers, rd_kafka_headers_t **kafkaHeaders)
{
   if (headers.empty()) {
      *kafkaHeaders = nullptr;
      return true;
   }

   *kafkaHeaders = rd_kafka_headers_new(static_cast<size_t>(headers.size()));
   if (!*kafkaHeaders) {
      m_errorMessage = "Failed to allocate Kafka headers object.";
      return false;
   }

   for (const auto &h : headers) {
      rd_kafka_resp_err_t rc = rd_kafka_header_add(*kafkaHeaders, h.name.c_str(), h.name.size(), h.value.c_str(), h.value.size());

      if (rc != RD_KAFKA_RESP_ERR_NO_ERROR) {
         m_errorMessage = "Error adding header '" + h.name + "': " + std::string(rd_kafka_err2str(rc));
         rd_kafka_headers_destroy(*kafkaHeaders);
         *kafkaHeaders = nullptr;
         return false;
      }
   }

   return true;
}

// Removes every message still queued or in-flight and serves their delivery
// reports (error __PURGE_QUEUE / __PURGE_INFLIGHT).
// Each queued message holds a pointer to an element of the caller's vector
// (RD_KAFKA_V_OPAQUE). produce() must not return while any of them is pending,
// otherwise dr_msg_cb would later write into a destroyed vector.
// In-flight messages may still reach the broker; they are reported as failed
// because their delivery can no longer be confirmed.
void KafkaProducer_impl::purgePendingMessages()
{
   if (rd_kafka_outq_len(m_kafka) == 0) {
      return;
   }

   rd_kafka_resp_err_t rc = rd_kafka_purge(m_kafka, RD_KAFKA_PURGE_F_QUEUE | RD_KAFKA_PURGE_F_INFLIGHT);
   if (rc != RD_KAFKA_RESP_ERR_NO_ERROR) {
      m_errorMessage += "\nError purging pending messages: " + std::string(rd_kafka_err2str(rc));
   }

   // Serve the delivery reports generated by the purge
   rd_kafka_flush(m_kafka, m_timeoutSec * 1000);

   if (rd_kafka_outq_len(m_kafka) > 0) {
      m_errorMessage += "\n" + std::to_string(rd_kafka_outq_len(m_kafka)) + " message(s) could not be purged from the queue.";
   }
}

bool KafkaProducer_impl::produce(std::vector<KafkaMessage> &messages)
{
   m_errorMessage = "";
   clearClientErrors();

   if (!m_connected) {
      m_errorMessage = "Not connected. Call connect() before produce().";
      return false;
   }

   discardStaleCallbacks();

   if (checkFatalError()) {
      return false;
   }

   if (messages.empty()) {
      return true;
   }

   // Enqueue all messages
   for (size_t i = 0; i < messages.size(); ++i) {
      KafkaMessage &msg = messages[i];

      rd_kafka_headers_t *kafkaHeaders = nullptr;

      if (!createHeaders(msg.headers, &kafkaHeaders)) {
         purgePendingMessages();
         appendClientErrors();
         return false;
      }

      int32_t partition = (msg.partition < 0) ? RD_KAFKA_PARTITION_UA : msg.partition;

      // An empty key is sent as a null key, so the partitioner spreads the
      // messages instead of hashing them all to the partition of "".
      const char *keyData = msg.key.empty() ? nullptr : msg.key.c_str();

      rd_kafka_resp_err_t rc = rd_kafka_producev(
         m_kafka,
         RD_KAFKA_V_RKT(m_topic),
         RD_KAFKA_V_PARTITION(partition),
         RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
         RD_KAFKA_V_KEY(keyData, msg.key.size()),
         RD_KAFKA_V_VALUE(const_cast<char *>(msg.payload.c_str()), msg.payload.size()),
         RD_KAFKA_V_HEADERS(kafkaHeaders),
         RD_KAFKA_V_OPAQUE(&msg),
         RD_KAFKA_V_END);

      if (rc == RD_KAFKA_RESP_ERR_NO_ERROR) {
         // kafkaHeaders ownership transferred to librdkafka
         kafkaHeaders = nullptr;

         // Poll periodically to trigger delivery callbacks
         if (((i + 1) % 100) == 0 || i == messages.size() - 1) {
            rd_kafka_poll(m_kafka, 0);
         }
      }
      else {
         if (m_errorMessage.empty()) {
            m_errorMessage = "Error enqueuing message " + std::to_string(i) + ": " + std::string(rd_kafka_err2str(rc));
         }
         else {
            m_errorMessage += "\nError enqueuing message " + std::to_string(i) + ": " + std::string(rd_kafka_err2str(rc));
         }

         if (kafkaHeaders) {
            rd_kafka_headers_destroy(kafkaHeaders);
         }

         purgePendingMessages();
         appendClientErrors();
         return false;
      }
   }

   // Flush — wait for all delivery confirmations
   rd_kafka_flush(m_kafka, m_timeoutSec * 1000);

   if (rd_kafka_outq_len(m_kafka) > 0) {
      m_errorMessage = "Flush timed out — " + std::to_string(rd_kafka_outq_len(m_kafka)) + " message(s) still pending in the queue.";

      // The pending messages reference 'messages' through their opaque pointer
      purgePendingMessages();
   }

   // The result is decided by the delivery reports only. Client errors raised
   // meanwhile (e.g. a broker reconnect) do not fail a delivered batch.
   auto isFailed = [](const KafkaMessage &m) {
      return !m.delivered || m.errorCode != RD_KAFKA_RESP_ERR_NO_ERROR;
   };

   auto failed = std::find_if(messages.begin(), messages.end(), isFailed);

   if (failed != messages.end()) {
      const auto failedCount = std::count_if(messages.begin(), messages.end(), isFailed);
      const std::string reason = (failed->errorCode != RD_KAFKA_RESP_ERR_NO_ERROR)
         ? std::string(rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(failed->errorCode)))
         : std::string("no delivery report received");

      const std::string deliveryError = std::to_string(failedCount) + " of " + std::to_string(messages.size()) +
         " message(s) not delivered. First failure (message " + std::to_string(failed - messages.begin()) + "): " + reason;

      if (m_errorMessage.empty()) {
         m_errorMessage = deliveryError;
      }
      else {
         m_errorMessage += "\n" + deliveryError;
      }

      appendClientErrors();
      return false;
   }

   if (!m_errorMessage.empty()) {
      appendClientErrors();
      return false;
   }

   return true;
}

// KafkaProducer — thin public wrapper (Pimpl)
KafkaProducer::KafkaProducer()
   : m_pImpl(std::make_unique<KafkaProducer_impl>())
{
}

KafkaProducer::~KafkaProducer() = default;

void KafkaProducer::setBroker(const std::string &broker)
{
   m_pImpl->setBroker(broker);
}

bool KafkaProducer::setTopic(const std::string &topic)
{
   return m_pImpl->setTopic(topic);
}

void KafkaProducer::setProperty(const std::string &p, const std::string &v)
{
   m_pImpl->setProperty(p, v);
}

void KafkaProducer::setTimeout(int t)
{
   m_pImpl->setTimeout(t);
}

bool KafkaProducer::connect()
{
   return m_pImpl->connect();
}

void KafkaProducer::disconnect()
{
   m_pImpl->disconnect();
}

bool KafkaProducer::isConnected() const
{
   return m_pImpl->isConnected();
}

bool KafkaProducer::produce(std::vector<KafkaMessage> &msgs)
{
   return m_pImpl->produce(msgs);
}

std::string KafkaProducer::getErrorMessage() const
{
   return m_pImpl->getErrorMessage();
}

void KafkaProducer::setTransactionalId(const std::string &transactionalId)
{
   m_pImpl->setTransactionalId(transactionalId);
}

bool KafkaProducer::beginTransaction()
{
   return m_pImpl->beginTransaction();
}

bool KafkaProducer::commitTransaction()
{
   return m_pImpl->commitTransaction();
}

bool KafkaProducer::abortTransaction()
{
   return m_pImpl->abortTransaction();
}
