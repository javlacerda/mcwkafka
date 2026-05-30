#ifndef _C_KAFKA_PRODUCER_H_
#define _C_KAFKA_PRODUCER_H_

#include <string>
#include <vector>
#include <memory>
#include <map>

class CKafkaProducer_impl;

struct EKafkaProducerMessageHeader 
{
   std::string name;
   std::string value;
};

struct EKafkaProducerMessage 
{
   EKafkaProducerMessage() 
   {
      sent = false;
      msgCallback = false;
      error = 0;
      partition = -1;
      offset = 0;
   }

   std::string message;
   std::string key;
   std::vector<EKafkaProducerMessageHeader> headers;

   bool sent;
   bool msgCallback;
   int error;
   int32_t partition;
   int64_t offset;
};

class CKafkaProducer 
{
public:
   CKafkaProducer();
   ~CKafkaProducer();

   void setBroker(const std::string &broker);
   void setTopic(const std::string &topic);
   void setTimeout(const int timeout);
   void setConfig(const std::string &property, const std::string &value);
   bool connect(const std::map<std::string, std::string> &kafkaConfig);
   void disconnect();
   bool produce(std::vector<EKafkaProducerMessage> &messages);

   std::string getErrorMessage() const;

private:
   std::unique_ptr<CKafkaProducer_impl> m_pImpl;
};

#endif


