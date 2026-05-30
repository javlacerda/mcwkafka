#ifndef _PRZ_KAFKA_CONSUMER_H_
#define _PRZ_KAFKA_CONSUMER_H_

#include <memory>
#include <string>
#include <extcomp.he>

#include "CKafkaConsumer.h"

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
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setConfig(EXTCompInfo *pEci);
   qbool consume(EXTCompInfo *pEci);
   qbool commit(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci);
   qbool connect(EXTCompInfo *pEci);
   void disconnect();

   std::string m_errorMessage;
   std::shared_ptr<CKafkaConsumer> m_kafkaConsumer;
};

#endif

