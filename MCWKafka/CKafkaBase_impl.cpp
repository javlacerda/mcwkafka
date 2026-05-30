/*
** MCWKafka - Omnis / Apache Kafka integration
** CKafkaBase_impl.cpp - Base class for CKafkaProducer and CKafkaConsumer
** Implements the "Pimpl Idiom" in order to avoid some linker problems between the librdkafka and Omnis code.
*/

#include "CKafkaBase_impl.h"

/*
** Error callback function
*/
void dr_error_cb(rd_kafka_t *rk, int err, const char *reason, void *opaque)
{
   if (opaque != nullptr) {
      EInfoError *infoError = reinterpret_cast<EInfoError *>(opaque);

      if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
         infoError->error = true;

      if (infoError->errorMessage.size() == 0) {
         infoError->errorMessage = std::to_string(err) + ": " + reason;
      }
      else {
         infoError->errorMessage = infoError->errorMessage + "\n" + std::to_string(err) + ": " + reason;
      }
   }
}

/*
** Constructor
*/
CKafkaBase_impl::CKafkaBase_impl() : 
   m_kafka(nullptr),
   m_kafkaConfig(nullptr),
   m_connected(false),
   m_timeout(10)
{
}

/*
** Destructor
*/
CKafkaBase_impl::~CKafkaBase_impl()
{
}

/*
** Sets the broker(s) url
*/
void CKafkaBase_impl::setBroker(const std::string &broker)
{
   setKafkaConfigItem("bootstrap.servers", broker);
}

/*
** Sets the topic name
*/
void CKafkaBase_impl::setTopic(const std::string &topic)
{
   m_topic = topic;
}

/*
** Sets the timeout value
*/
void CKafkaBase_impl::setTimeout(const int timeout)
{
   m_timeout = timeout;
}

/*
** Sets the configuration item in a rd_kafka_conf_t object.
*/
bool CKafkaBase_impl::setKafkaConfigItem(const std::string &item, const std::string &value)
{
   char errorMessage[512];

   if (!initKafkaConfig())
      return false;

   rd_kafka_conf_res_t retCode = rd_kafka_conf_set(m_kafkaConfig, item.c_str(), value.c_str(), errorMessage, sizeof(errorMessage));
   if (retCode != RD_KAFKA_CONF_OK)
      m_errorMessage = "Error setting the property  \'" + item + "\': " + errorMessage;

   return (retCode == RD_KAFKA_CONF_OK);
}

/*
** Sets a group of kafka configuration itens
*/
bool CKafkaBase_impl::setKafkaConfig(const std::map<std::string, std::string> &kafkaConfig)
{
   for (const auto &configItem : kafkaConfig) {
      bool retCode = false;
      if (configItem.first == "brokers") {
         retCode = setKafkaConfigItem("bootstrap.servers", configItem.second);
      }
      else if (configItem.first == "topic") {
         m_topic = configItem.second;
         retCode = true;
      }
      else if (configItem.first == "timeout") {
         m_timeout = std::stoi(configItem.second);
         retCode = true;
      }
      else {
         retCode = setKafkaConfigItem(configItem.first, configItem.second);
      }

      if (!retCode)
         return false;
   }
   return true;
}

/*
** Returns the error message generated in the last operation
*/
std::string CKafkaBase_impl::getErrorMessage() const
{
   return m_errorMessage;
}
