/*
** MCWKafka - Omnis / Apache Kafka integration
** CKafkaConsumer.cpp - Class that implements an Apache Kafka consumer
*/

#include "CKafkaConsumer.h"
#include "CKafkaBase_impl.h"

/*
** Internal class used in the Pimpl Pattern. Implements the Consumer.
*/
class CKafkaConsumer_impl : public CKafkaBase_impl
{
public:
   CKafkaConsumer_impl();
   ~CKafkaConsumer_impl();
   virtual bool connect(const std::map<std::string, std::string> &kafkaConfig);
   virtual void disconnect();

   void setGroupId(const std::string &groupId);
   bool consume(EKafkaConsumerMessage &consumerMessage, bool &timeout);
   bool commit();

protected:
   virtual bool initKafkaConfig();

private:
   rd_kafka_message_t *m_kafkaMessage;
};

/*
** Construtor
*/
CKafkaConsumer_impl::CKafkaConsumer_impl() : CKafkaBase_impl(), m_kafkaMessage(nullptr)
{
}

/*
** Destructor
*/
CKafkaConsumer_impl::~CKafkaConsumer_impl()
{
   disconnect();
}

/*
** Creates and initializes the rd_kafka_conf_t objet that will be used in the connection process.
*/
bool CKafkaConsumer_impl::initKafkaConfig()
{
   if (m_kafkaConfig == nullptr) {
      m_kafkaConfig = rd_kafka_conf_new();

      setKafkaConfigItem("auto.offset.reset", "earliest");
      setKafkaConfigItem("enable.auto.commit", "false");

      rd_kafka_conf_set_error_cb(m_kafkaConfig, dr_error_cb);
      rd_kafka_conf_set_log_cb(m_kafkaConfig, nullptr);
      rd_kafka_conf_set_opaque(m_kafkaConfig, &m_infoError);
   }
   return true;
}

/*
** Sets the group-id property
*/
void CKafkaConsumer_impl::setGroupId(const std::string &groupId)
{
   setKafkaConfigItem("group.id", groupId);
}

/*
** Establishes a connection to the broker.
*/
bool CKafkaConsumer_impl::connect(const std::map<std::string, std::string> &kafkaConfig)
{
   if (m_connected)
      return true;

   if (kafkaConfig.size() > 0) {
      if (!setKafkaConfig(kafkaConfig))
         return false;
   }
   else {
      if (!initKafkaConfig())
         return false;
   }

   char errorMessage[512];
   m_kafka = rd_kafka_new(RD_KAFKA_CONSUMER, m_kafkaConfig, errorMessage, sizeof(errorMessage));
   if (!m_kafka) {
      m_errorMessage = "Error when creating the consumer: " + std::string(errorMessage);
      return false;
   }

   m_kafkaConfig = nullptr; // The value pointed by kafkaConf is now owned by the m_kafkaProducer

   rd_kafka_resp_err_t err = rd_kafka_poll_set_consumer(m_kafka);
   if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      m_errorMessage = "Error when setting de coonsumer: " + std::string(rd_kafka_err2str(err));
      rd_kafka_destroy(m_kafka);
      m_kafka = nullptr;
      return false;
   }

   rd_kafka_topic_partition_list_t *subscription = rd_kafka_topic_partition_list_new(1);
   rd_kafka_topic_partition_list_add(subscription, m_topic.c_str(), RD_KAFKA_PARTITION_UA);

   err = rd_kafka_subscribe(m_kafka, subscription);
   if (err) {
      m_errorMessage = "Error when subscribing to the topic: " + std::string(rd_kafka_err2str(err));
      rd_kafka_topic_partition_list_destroy(subscription);
      rd_kafka_destroy(m_kafka);
      m_kafka = nullptr;
      return false;
   }

   rd_kafka_topic_partition_list_destroy(subscription);

   m_connected = true;
   return true;
}

/*
** Ends the connection to the broker
*/
void CKafkaConsumer_impl::disconnect()
{
   if (m_kafkaMessage) {
      rd_kafka_message_destroy(m_kafkaMessage);
      m_kafkaMessage = nullptr;
   }

   if (m_connected) {
      if (m_kafka) {
         rd_kafka_consumer_close(m_kafka);
         rd_kafka_destroy(m_kafka);
      }
      m_connected = false;
   }
}

/*
** Consumes one message
*/
bool CKafkaConsumer_impl::consume(EKafkaConsumerMessage &consumerMessage, bool &timeout)
{
   m_errorMessage = "";
   m_infoError.clear();
   timeout = false;

   if (!m_connected) {
      m_errorMessage = "Not connected.";
      return false;
   }

   bool retCode = false;
   rd_kafka_message_t *kafkaMessage = rd_kafka_consumer_poll(m_kafka, m_timeout * 1000); 
   if (!kafkaMessage) {
      rd_kafka_resp_err_t err = rd_kafka_last_error();
      if (err == RD_KAFKA_RESP_ERR__TIMED_OUT) { // Timeout means no messages to consume.
         retCode = true;
         timeout = true;
      }
      else {
         m_errorMessage = "Error when calling the function rd_kafka_consumer_poll: " + std::string(rd_kafka_err2str(err)) + m_infoError.errorMessage;
      }
   }
   else {
      if (kafkaMessage->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
         if (m_kafkaMessage)
            rd_kafka_message_destroy(m_kafkaMessage);

         m_kafkaMessage = kafkaMessage;
         consumerMessage.offset = m_kafkaMessage->offset;
         consumerMessage.partition = m_kafkaMessage->partition;
         if (m_kafkaMessage->key)
            consumerMessage.key.assign(reinterpret_cast<char *>(m_kafkaMessage->key), m_kafkaMessage->key_len);
         if (m_kafkaMessage->payload)
            consumerMessage.message.assign(reinterpret_cast<char *>(m_kafkaMessage->payload), m_kafkaMessage->len);

         rd_kafka_headers_t *kafkaHeaders;
         if (rd_kafka_message_headers(m_kafkaMessage, &kafkaHeaders) == RD_KAFKA_RESP_ERR_NO_ERROR) {
            size_t idx = 0;
            size_t headerValueSize;
            const char *headerName;
            const void *headerValue;

            while (!rd_kafka_header_get_all(kafkaHeaders, idx++, &headerName, &headerValue, &headerValueSize)) {
               if (headerValue) {
                  EKafkaConsumerMessageHeader header;
                  header.name = headerName;
                  header.value.assign(reinterpret_cast<const char *>(headerValue), headerValueSize);
                  consumerMessage.headers.push_back(header);
               }
            }
         }

         retCode = true;
      }
      else {
         m_errorMessage = "Error when receiving the message: " + std::string(rd_kafka_message_errstr(m_kafkaMessage)) + m_infoError.errorMessage;
      }
   }

   return retCode;
}

/*
** Commit the last message read
*/
bool CKafkaConsumer_impl::commit()
{
   if (!m_connected) {
      m_errorMessage = "Not connected.";
      return false;
   }

   if (!m_kafkaMessage) {
      m_errorMessage = "No current message.";
      return false;
   }

   rd_kafka_resp_err_t err = rd_kafka_commit_message(m_kafka, m_kafkaMessage, 0);
   if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
      m_errorMessage = "Error when calling the rd_kafka_commit_message function: " +  std::string(rd_kafka_err2str(err));

   return err == RD_KAFKA_RESP_ERR_NO_ERROR;
}

/*
** Apache Kafka Consumer class. Just a wrapper for the CKafkaConsumer_impl class.
*/
CKafkaConsumer::CKafkaConsumer() : m_pImpl(new CKafkaConsumer_impl())
{
}

CKafkaConsumer::~CKafkaConsumer()
{
}

void CKafkaConsumer::setBroker(const std::string &broker)
{
   m_pImpl->setBroker(broker);
}

void CKafkaConsumer::setTopic(const std::string &topic)
{
   m_pImpl->setTopic(topic);
}

void CKafkaConsumer::setGroupId(const std::string &groupId)
{
   m_pImpl->setGroupId(groupId);
}

void CKafkaConsumer::setTimeout(const int timeout)
{
   m_pImpl->setTimeout(timeout);
}

void CKafkaConsumer::setConfig(const std::string &property, const std::string &value)
{
   m_pImpl->setKafkaConfigItem(property, value);
}

bool CKafkaConsumer::consume(EKafkaConsumerMessage &consumerMessage, bool &timeout)
{
   return m_pImpl->consume(consumerMessage, timeout);
}

bool CKafkaConsumer::connect(const std::map<std::string, std::string> &kafkaConfig)
{
   return m_pImpl->connect(kafkaConfig);
}

void CKafkaConsumer::disconnect()
{
   m_pImpl->disconnect();
}

bool CKafkaConsumer::commit()
{
   return m_pImpl->commit();
}

std::string CKafkaConsumer::getErrorMessage() const
{
   return m_pImpl->getErrorMessage();
}
