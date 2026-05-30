/*
** MCWKafka - Omnis / Apache Kafka integration
** CKafkaProducer.cpp - Class that implements an Apache Kafka producer
*/

#include "CKafkaProducer.h"
#include "CKafkaBase_impl.h"

#include <algorithm>

/*
** Callback function. Called for each message sent.
*/
static void dr_msg_cb(rd_kafka_t *rk, const rd_kafka_message_t *rkmessage, void *opaque)
{
   if (rkmessage->_private != nullptr) {
      EKafkaProducerMessage *operationInfo = reinterpret_cast<EKafkaProducerMessage *>(rkmessage->_private);
      operationInfo->msgCallback = true;
      operationInfo->error = rkmessage->err;
      operationInfo->sent = (rkmessage->err == RD_KAFKA_RESP_ERR_NO_ERROR);
      operationInfo->offset = rkmessage->offset;
      operationInfo->partition = rkmessage->partition;
   }
}

/*
** Internal class used in the Pimpl Pattern. Implements the Producer.
*/
class CKafkaProducer_impl : public CKafkaBase_impl
{
public:
   CKafkaProducer_impl();
   virtual ~CKafkaProducer_impl();
   virtual bool connect(const std::map<std::string, std::string> &kafkaConfig);
   virtual void disconnect();
   bool produce(std::vector<EKafkaProducerMessage> &messages);

protected:
   virtual bool initKafkaConfig();

private:
   bool createHeaders(const std::vector<EKafkaProducerMessageHeader> &headers, rd_kafka_headers_t **kafkaHeaders);
   bool validate();

   rd_kafka_topic_t *m_kafkaTopic;
};

/*
** Constructor
*/
CKafkaProducer_impl::CKafkaProducer_impl() : CKafkaBase_impl(), m_kafkaTopic(nullptr)
{
}

/*
** Destructor
*/
CKafkaProducer_impl::~CKafkaProducer_impl()
{
   disconnect();
}

/*
** Creates and initializes the rd_kafka_conf_t objet that will be used in the connection process.
*/
bool CKafkaProducer_impl::initKafkaConfig()
{
   if (m_kafkaConfig == nullptr) {
      m_kafkaConfig = rd_kafka_conf_new();

      rd_kafka_conf_set_dr_msg_cb(m_kafkaConfig, dr_msg_cb);
      rd_kafka_conf_set_error_cb(m_kafkaConfig, dr_error_cb);
      rd_kafka_conf_set_log_cb(m_kafkaConfig, nullptr);
      rd_kafka_conf_set_opaque(m_kafkaConfig, &m_infoError);
   }
   return true;
}

/*
** Establishes a connection to the broker.
*/
bool CKafkaProducer_impl::connect(const std::map<std::string, std::string> &kafkaConfig)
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

   if (!validate())
      return false;

   char errorMessage[512];
   m_kafka = rd_kafka_new(RD_KAFKA_PRODUCER, m_kafkaConfig, errorMessage, sizeof(errorMessage));
   if (!m_kafka) {
      m_errorMessage = "Error when creating the producer: " + std::string(errorMessage);
      return false;
   }

   m_kafkaConfig = nullptr; // The value pointed by mKafkaConf is now owned by m_kafkaProducer.

   rd_kafka_topic_conf_t *topicConf = rd_kafka_topic_conf_new();
   m_kafkaTopic = rd_kafka_topic_new(m_kafka, m_topic.c_str(), topicConf);
   if (!m_kafkaTopic) {
      m_errorMessage = "Error when creating the topic object: " + std::string(rd_kafka_err2str(rd_kafka_last_error()));
      rd_kafka_topic_conf_destroy(topicConf);
      rd_kafka_destroy(m_kafka);
      m_kafka = nullptr;
      return false;
   }

   topicConf = nullptr; // The value pointed by topicConf its now owned by m_kafkaTopic
   m_connected = true;
   return true;
}

/*
** Ends the connection with the broker
*/
void CKafkaProducer_impl::disconnect()
{
   if (m_connected) {
      if (m_kafkaTopic)
         rd_kafka_topic_destroy(m_kafkaTopic);

      if (m_kafka)
         rd_kafka_destroy(m_kafka);

      m_connected = false;
   }
}

/*
** Generates and sends messages
*/
bool CKafkaProducer_impl::produce(std::vector<EKafkaProducerMessage> &lstMessages)
{
   m_errorMessage = "";
   m_infoError.clear();

   if (!m_connected) {
      m_errorMessage = "Not connected.";
      return false;
   }

   for (int i = 0; i < lstMessages.size(); ++i) {
      rd_kafka_headers_t *kafkaHeaders = nullptr;
      if (!createHeaders(lstMessages[i].headers, &kafkaHeaders))
         return false;

      rd_kafka_resp_err_t rcProduce = rd_kafka_producev(
         m_kafka,
         RD_KAFKA_V_RKT(m_kafkaTopic),
         RD_KAFKA_V_PARTITION(lstMessages[i].partition < 0 ? RD_KAFKA_PARTITION_UA : lstMessages[i].partition),
         RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
         //RD_KAFKA_V_MSGFLAGS(0),
         RD_KAFKA_V_KEY(lstMessages[i].key.c_str(), lstMessages[i].key.size()),
         RD_KAFKA_V_VALUE(const_cast<char *>(lstMessages[i].message.c_str()), lstMessages[i].message.size()),
         RD_KAFKA_V_HEADERS(kafkaHeaders),
         RD_KAFKA_V_OPAQUE(&lstMessages[i]),
         RD_KAFKA_V_END);

      if (rcProduce == RD_KAFKA_RESP_ERR_NO_ERROR) {
         kafkaHeaders = nullptr; // The list of header is now owned by the m_kafka object
         if (((i + 1) % 100) == 0 || i == (lstMessages.size() - 1))
            rd_kafka_poll(m_kafka, m_timeout * 1000);
      }
      else {
         m_errorMessage = "Error delivering the message: " + std::string(rd_kafka_err2str(rcProduce));
         rd_kafka_headers_destroy(kafkaHeaders);
         break;
      }
   }

   rd_kafka_flush(m_kafka, m_timeout * 1000);
   if (rd_kafka_outq_len(m_kafka) > 0) {
      if (m_infoError.errorMessage.size() > 0) 
         m_errorMessage = m_infoError.errorMessage;
      else
         m_errorMessage = "The message queue still has pending messages. Please, check in the broker if the actual message was sent.";
   }

   auto infoCallback = std::find_if(
      lstMessages.begin(), 
      lstMessages.end(), 
      [](EKafkaProducerMessage const &e) { return !e.msgCallback || e.error != RD_KAFKA_RESP_ERR_NO_ERROR; });

   if (infoCallback != lstMessages.end()) {
      if (m_errorMessage.size() == 0)
         m_errorMessage = rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(infoCallback->error));
      else
         m_errorMessage = m_errorMessage + "\n" + rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(infoCallback->error));
   }
   
   return (!m_infoError.error && infoCallback == lstMessages.end());
}

/*
** Generates the headers list to send with the message
*/
bool CKafkaProducer_impl::createHeaders(const std::vector<EKafkaProducerMessageHeader> &headers, rd_kafka_headers_t **kafkaHeaders)
{
   if (headers.size() > 0) {
      *kafkaHeaders = rd_kafka_headers_new(headers.size());
      for (const auto &header : headers) {
         rd_kafka_resp_err_t rcAddHeader = rd_kafka_header_add(*kafkaHeaders, header.name.c_str(), header.name.size(), header.value.c_str(), header.value.size());
         if (rcAddHeader != RD_KAFKA_RESP_ERR_NO_ERROR) {
            m_errorMessage = "Error creating the header list: " + std::string(rd_kafka_err2str(rcAddHeader));
            return false;
         }
      }
   }
   else {
      *kafkaHeaders = nullptr;
   }
   return true;
}

/*
** Validations that should be done before connecting to the broker.
*/
bool CKafkaProducer_impl::validate()
{
   if (!m_kafkaConfig) {
      m_errorMessage = "Kafka configuration not defined.";
      return false;
   }

   size_t valueSize = 0;
   rd_kafka_conf_res_t retCode = rd_kafka_conf_get(m_kafkaConfig, "bootstrap.servers", nullptr, &valueSize);
   if (retCode != RD_KAFKA_CONF_OK) {
      m_errorMessage = "Error getting information size of the property  \'bootstrap.servers\'.";
      return false;
   }

   if (valueSize == 0) {
      m_errorMessage = "It is mandatory to indicate, at least, one broker.";
      return false;
   }

   return true;
}

/*
** Apache Kafka Producer class. Just a wrapper for the CKafkaProducer_impl class.
*/
CKafkaProducer::CKafkaProducer() : m_pImpl(new CKafkaProducer_impl())
{
}

CKafkaProducer::~CKafkaProducer()
{
}

void CKafkaProducer::setBroker(const std::string &broker)
{
   m_pImpl->setBroker(broker);
}

void CKafkaProducer::setTopic(const std::string &topic)
{
   m_pImpl->setTopic(topic);
}

void CKafkaProducer::setTimeout(const int timeout)
{
   m_pImpl->setTimeout(timeout);
}

void CKafkaProducer::setConfig(const std::string &property, const std::string &value)
{
   m_pImpl->setKafkaConfigItem(property, value);
}

bool CKafkaProducer::connect(const std::map<std::string, std::string> &kafkaConfig)
{
   return m_pImpl->connect(kafkaConfig);
}

void CKafkaProducer::disconnect()
{
   m_pImpl->disconnect();
}

bool CKafkaProducer::produce(std::vector<EKafkaProducerMessage> &lstMessages)
{
   return m_pImpl->produce(lstMessages);
}

std::string CKafkaProducer::getErrorMessage() const
{
   return m_pImpl->getErrorMessage();
}
