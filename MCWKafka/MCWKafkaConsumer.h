// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaConsumer.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_KAFKA_CONSUMER_H_
#define _MCW_KAFKA_CONSUMER_H_

#include <memory>
#include <string>
#include <extcomp.he>

#include "KafkaConsumer.h"

class MCWKafkaConsumer
{
private:

public:
   qobjinst m_objPtr;

public:
   MCWKafkaConsumer(qobjinst pObjPtr);
   MCWKafkaConsumer(qobjinst pObjPtr, const MCWKafkaConsumer *src);
   ~MCWKafkaConsumer();
   void setObject(qobjinst pObjPtr, const MCWKafkaConsumer *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setBroker(EXTCompInfo *pEci);
   qbool setTopic(EXTCompInfo *pEci);
   qbool setGroupId(EXTCompInfo *pEci);
   qbool setClientId(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setPartition(EXTCompInfo *pEci);
   //qbool setAutoCommit(EXTCompInfo *pEci);
   qbool setProperty(EXTCompInfo *pEci);
   qbool consume(EXTCompInfo *pEci);
   qbool commit(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci) const;
   qbool connect();
   void disconnect();

   std::string m_errorMessage;
   std::shared_ptr<KafkaConsumer> m_kafkaConsumer;
};

#endif

