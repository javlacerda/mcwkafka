#ifndef _C_KAFKA_CONSUMER_H_
#define _C_KAFKA_CONSUMER_H_

#include <string>
#include <memory>
#include <vector>
#include <map>

class CKafkaConsumer_impl;

struct EKafkaConsumerMessageHeader 
{
   std::string name;
   std::string value;
};

struct EKafkaConsumerMessage
{
   EKafkaConsumerMessage()
   {
      error = 0;
      partition = 0;
      offset = 0;
   }

   std::string message;
   std::string key;
   std::vector<EKafkaConsumerMessageHeader> headers;

   int error;
   int32_t partition;
   int64_t offset;
};

class CKafkaConsumer
{
public:
   CKafkaConsumer();
   ~CKafkaConsumer();

   void setBroker(const std::string &broker);
   void setTopic(const std::string &topic);
   void setGroupId(const std::string &groupId);
   void setTimeout(const int timeout);
   void setConfig(const std::string &property, const std::string &value);
   bool consume(EKafkaConsumerMessage &consumerMessage, bool &timeout);
   bool commit();
   bool connect(const std::map<std::string, std::string> &kafkaConfig);
   void disconnect();

   std::string getErrorMessage() const;

private:
   std::unique_ptr<CKafkaConsumer_impl> m_pImpl;
};

#endif


