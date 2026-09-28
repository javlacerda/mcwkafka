// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaAvroConsumer.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_KAFKA_AVRO_CONSUMER_H_
#define _MCW_KAFKA_AVRO_CONSUMER_H_

#include <memory>
#include <string>
#include <extcomp.he>

#include "KafkaAvroConsumer.h"

class MCWKafkaAvroConsumer
{
private:

public:
   qobjinst m_objPtr;

public:
   MCWKafkaAvroConsumer(qobjinst pObjPtr);
   MCWKafkaAvroConsumer(qobjinst pObjPtr, const MCWKafkaAvroConsumer *src);
   ~MCWKafkaAvroConsumer();
   void setObject(qobjinst pObjPtr, const MCWKafkaAvroConsumer *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setBroker(EXTCompInfo *pEci);
   qbool setTopic(EXTCompInfo *pEci);
   qbool setSchemaRegistryUrl(EXTCompInfo *pEci);
   qbool setGroupId(EXTCompInfo *pEci);
   qbool setClientId(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setPartition(EXTCompInfo *pEci);
   //qbool setAutoCommit(EXTCompInfo *pEci);
   qbool setProperty(EXTCompInfo *pEci);
   qbool setKeyAvroEnabled(EXTCompInfo *pEci);
   qbool consume(EXTCompInfo *pEci);
   qbool commit(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci) const;
   qbool connect();
   void disconnect();

   std::string m_errorMessage;
   std::shared_ptr<KafkaAvroConsumer> m_kafkaConsumer;
};

#endif

