#ifndef _PRZ_KAFKA_PRODUCER_H_
#define _PRZ_KAFKA_PRODUCER_H_

#include <string>
#include <memory>
#include <extcomp.he>

#include "CKafkaProducer.h"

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
   qbool setConfig(EXTCompInfo *pEci);
   qbool produce(EXTCompInfo *pEci);
   qbool produceFromList(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci);
   qbool connect(EXTCompInfo *pEci);
   void disconnect();

   std::string m_errorMessage;
   std::shared_ptr<CKafkaProducer> m_kafkaProducer;
};

#endif
