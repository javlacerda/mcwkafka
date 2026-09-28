// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWSchemaUtils.h - Omnis class that binds the Omnis code with the librdkafka code.

#ifndef _MCW_SCHEMA_UTILS_H_
#define _MCW_SCHEMA_UTILS_H_

#include <string>
#include <memory>
#include <extcomp.he>

#include "SchemaUtils.h"

class MCWSchemaUtils
{
public:
   qobjinst m_objPtr;

public:
   MCWSchemaUtils(qobjinst pObjPtr);
   MCWSchemaUtils(qobjinst pObjPtr, const MCWSchemaUtils *src);
   ~MCWSchemaUtils();
   void setObject(qobjinst pObjPtr, const MCWSchemaUtils *src);

   qbool methodCall(EXTCompInfo *pEci);

private:
   qbool setUrl(EXTCompInfo *pEci);
   qbool setTimeout(EXTCompInfo *pEci);
   qbool setCredentials(EXTCompInfo *pEci);
   void getErrorMessage(EXTCompInfo *pEci) const;
   qbool getSubjects(EXTCompInfo *pEci);
   qbool getSchemaBySubject(EXTCompInfo *pEci);
   qbool getSchemaById(EXTCompInfo *pEci);
   qbool registerSchema(EXTCompInfo *pEci);

   std::string m_errorMessage;
   std::shared_ptr<SchemaUtils> m_schemaUtils;
};

#endif
