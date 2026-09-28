// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaUtils.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_KAFKA_UTILS_H_
#define _MCW_KAFKA_UTILS_H_

#include <string>
#include <memory>
#include <extcomp.he>

#include "KafkaUtils.h"

class MCWKafkaUtils
{
public:
   qobjinst m_objPtr;

public:
   MCWKafkaUtils(qobjinst pObjPtr);
   MCWKafkaUtils(qobjinst pObjPtr, const MCWKafkaUtils *src);
   ~MCWKafkaUtils();
   void setObject(qobjinst pObjPtr, const MCWKafkaUtils *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setBroker(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setProperty(EXTCompInfo *pEci);
   qbool setIncludeInternalTopics(EXTCompInfo *pEci);
   qbool getTopics(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci) const;
   qbool connect();
   void disconnect();

   std::string m_errorMessage;
   std::shared_ptr<KafkaUtils> m_kafkaUtils;
};

#endif
