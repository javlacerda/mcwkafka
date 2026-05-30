#ifndef _C_KAFKA_BASE_IMPL_H_
#define _C_KAFKA_BASE_IMPL_H_

#include <string>
#include <map>
#include <librdkafka/rdkafka.h>

/*
** Structure used in the error callback function
*/
struct EInfoError
{
   EInfoError()
   {
      clear();
   }

   void clear()
   {
      errorMessage = "";
      error = false;
   }

   bool error;
   std::string errorMessage;
};

/*
** Error callback function
*/
void dr_error_cb(rd_kafka_t *rk, int err, const char *reason, void *opaque);

/*
** Base class for the internal producer and consumer classes
*/
class CKafkaBase_impl
{
public:
   CKafkaBase_impl();
   virtual ~CKafkaBase_impl();

   void setBroker(const std::string &broker);
   void setTopic(const std::string &topic);
   void setTimeout(const int timeout);
   bool setKafkaConfigItem(const std::string &item, const std::string &value);
   std::string getErrorMessage() const;
   virtual bool connect(const std::map<std::string, std::string> &kafkaConfig) = 0;
   virtual void disconnect() = 0;

protected:
   virtual bool initKafkaConfig() = 0;
   bool setKafkaConfig(const std::map<std::string, std::string> &kafkaConfig);

protected:
   EInfoError m_infoError;
   rd_kafka_t *m_kafka;
   rd_kafka_conf_t *m_kafkaConfig;
   std::string m_topic;
   std::string m_errorMessage;
   bool m_connected;
   int m_timeout;
};

#endif


