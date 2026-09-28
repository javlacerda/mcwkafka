// Prozis.Tech, S. A. 2026
// MCWAvroKafka - Omnis / Apache Kafka integration
// MCWKafkaAvroProducer.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_KAFKA_AVRO_PRODUCER_H_
#define _MCW_KAFKA_AVRO_PRODUCER_H_

#include <string>
#include <memory>
#include <extcomp.he>

#include "KafkaAvroProducer.h"

class MCWKafkaAvroProducer
{
private:

public:
   qobjinst m_objPtr;

public:
   MCWKafkaAvroProducer(qobjinst pObjPtr);
   MCWKafkaAvroProducer(qobjinst pObjPtr, const MCWKafkaAvroProducer *src);
   ~MCWKafkaAvroProducer();
   void setObject(qobjinst pObjPtr, const MCWKafkaAvroProducer *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setBroker(EXTCompInfo *pEci);
   qbool setTopic(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setSchemaRegistryUrl(EXTCompInfo *pEci);
   qbool setSchema(EXTCompInfo *pEci);
   qbool setKeySchema(EXTCompInfo *pEci);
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
   std::shared_ptr<KafkaAvroProducer> m_kafkaProducer;
};

#endif
