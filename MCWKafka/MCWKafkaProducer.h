// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaProducer.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_KAFKA_PRODUCER_H_
#define _MCW_KAFKA_PRODUCER_H_

#include <string>
#include <memory>
#include <extcomp.he>

#include "KafkaProducer.h"

class MCWKafkaProducer
{
private:

public:
   qobjinst m_objPtr;

public:
   MCWKafkaProducer(qobjinst pObjPtr);
   MCWKafkaProducer(qobjinst pObjPtr, const MCWKafkaProducer *src);
   ~MCWKafkaProducer();
   void setObject(qobjinst pObjPtr, const MCWKafkaProducer *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setBroker(EXTCompInfo *pEci);
   qbool setTopic(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setProperty(EXTCompInfo *pEci);
   qbool produce(EXTCompInfo *pEci);
   qbool produceFromList(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci) const;
   qbool connect();
   void disconnect();
   qbool setTransactionalId(EXTCompInfo *pEci);
   qbool beginTransaction();
   qbool commitTransaction();
   qbool abortTransaction();

   std::string m_errorMessage;
   std::shared_ptr<KafkaProducer> m_kafkaProducer;
};

#endif
