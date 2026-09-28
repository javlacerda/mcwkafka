// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWSchemaUtils.cpp - Omnis class that binds the Omnis code with the librdkafka code.

#include "MCWSchemaUtils.h"
#include "MCWKafka.h"
#include "Utils.h"

// Constructor
MCWSchemaUtils::MCWSchemaUtils(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_schemaUtils(std::make_shared<SchemaUtils>())
{
}

// Omnis copy constructor
MCWSchemaUtils::MCWSchemaUtils(qobjinst pObjPtr, const MCWSchemaUtils *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

// Helper method for the copy process
void MCWSchemaUtils::setObject(qobjinst pObjPtr, const MCWSchemaUtils * sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_schemaUtils = sourceObject->m_schemaUtils;
}

// Destrutor
MCWSchemaUtils::~MCWSchemaUtils()
{
}

// Entry point for calling the class methods
qbool MCWSchemaUtils::methodCall(EXTCompInfo * pEci)
{
   qlong funcId = ECOgetId(pEci);

   if (funcId == cGetErrorMessageFunction) {
      getErrorMessage(pEci);
      return qtrue;
   }

   qbool rtnCode = qfalse;
   m_errorMessage = "";

   switch (funcId) {
   case cSetSchemaRegistryUrlFunction:
      rtnCode = setUrl(pEci);
      break;
   case cSetTimeoutFunction:
      rtnCode = setTimeout(pEci);
      break;
   case cSetSchemaRegistryCredentialsFunction:
      rtnCode = setCredentials(pEci);
      break;
   case cGetSubjectsFunction:
      rtnCode = getSubjects(pEci);
      break;
   case cGetSchemaBySubjectFunction:
      rtnCode = getSchemaBySubject(pEci);
      break;
   case cGetSchemaByIdFunction:
      rtnCode = getSchemaById(pEci);
      break;
   case cRegisterSchemaFunction:
      rtnCode = registerSchema(pEci);
      break;
   }

   EXTfldval rtnVal;
   boolToEXTfldval((rtnCode == qtrue), rtnVal);
   ECOaddParam(pEci, &rtnVal);
   return rtnCode;
}

/*
** Sets the schema registry url
*/
qbool MCWSchemaUtils::setUrl(EXTCompInfo * pEci)
{
   std::string url;
   if (!getStringFromEXTCompInfo(pEci, 1, url)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_schemaUtils->setUrl(url);
   return qtrue;
}

// Sets the timeout value
qbool MCWSchemaUtils::setTimeout(EXTCompInfo * pEci)
{
   int timeout;
   if (!getIntFromEXTCompInfo(pEci, 1, timeout)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_schemaUtils->setTimeout(timeout);
   return qtrue;
}

// Sets tjhe credentials used to connecto to the server
qbool MCWSchemaUtils::setCredentials(EXTCompInfo * pEci)
{
   std::string user;
   if (!getStringFromEXTCompInfo(pEci, 1, user)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   std::string password;
   if (!getStringFromEXTCompInfo(pEci, 2, password)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   m_schemaUtils->setCredentials(user, password);
   return qtrue;
}

// Returns the error message of the last operation
void MCWSchemaUtils::getErrorMessage(EXTCompInfo * pEci) const
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

// Returns a list with all the subjects of the schema registry
qbool MCWSchemaUtils::getSubjects(EXTCompInfo *pEci)
{
   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 1, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 1 or it is not a list.";
      return qfalse;
   }

   retList->clear(listVlen);
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Topics");

   std::vector<std::string> subjects;

   bool retVal = m_schemaUtils->getSubjects(subjects);
   if (retVal) {
      for (const auto &subject : subjects) {
         qlong numLin = retList->insertRow();
         stringToEXTqlist(numLin, 1, subject, retList.get());
      }
      ECOsetParameterChanged(pEci, 1);
   }
   else {
      m_errorMessage = m_schemaUtils->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

// Returns a row with information about the last version of a schema from the subject
qbool MCWSchemaUtils::getSchemaBySubject(EXTCompInfo *pEci)
{
   std::string subject;
   if (!getStringFromEXTCompInfo(pEci, 1, subject)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 2, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 2 or it is not a list or row.";
      return qfalse;
   }

   //std::vector<std::string> subjects;
   SchemaInfo schemaInfo;

   bool retVal = m_schemaUtils->getSchemaBySubject(subject, schemaInfo);
   if (retVal) {
      retList->clear(listVlen);
      addIntegerColToEXTqlist(retList.get(), "Id");
      addCharacterColToEXTqlist(retList.get(), maxcharlen, "Schema");
      addIntegerColToEXTqlist(retList.get(), "Version");
      addCharacterColToEXTqlist(retList.get(), maxcharlen, "Type");

      qlong numLin = retList->insertRow();
      intToEXTqlist(numLin, 1, schemaInfo.schemaId, retList.get());
      stringToEXTqlist(numLin, 2, schemaInfo.schemaStr, retList.get());
      intToEXTqlist(numLin, 3, schemaInfo.version, retList.get());
      stringToEXTqlist(numLin, 4, schemaInfo.schemaType, retList.get());
      ECOsetParameterChanged(pEci, 2);
   }
   else {
      m_errorMessage = m_schemaUtils->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

// Returns a row with information about the a schema from its id
qbool MCWSchemaUtils::getSchemaById(EXTCompInfo *pEci)
{
   int id;
   if (!getIntFromEXTCompInfo(pEci, 1, id)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 2, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 2 or it is not a list or row.";
      return qfalse;
   }

   SchemaInfo schemaInfo;

   bool retVal = m_schemaUtils->getSchemaById(id, schemaInfo);
   if (retVal) {
      retList->clear(listVlen);
      addIntegerColToEXTqlist(retList.get(), "Id");
      addCharacterColToEXTqlist(retList.get(), maxcharlen, "Schema");

      qlong numLin = retList->insertRow();
      intToEXTqlist(numLin, 1, schemaInfo.schemaId, retList.get());
      stringToEXTqlist(numLin, 2, schemaInfo.schemaStr, retList.get());
      ECOsetParameterChanged(pEci, 2);
   }
   else {
      m_errorMessage = m_schemaUtils->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

// Registers a schema under the specified subject and returns its metadata
qbool MCWSchemaUtils::registerSchema(EXTCompInfo *pEci)
{
   std::string subject;
   if (!getStringFromEXTCompInfo(pEci, 1, subject)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   std::string schema;
   if (!getStringFromEXTCompInfo(pEci, 2, schema)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 3, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 3 or it is not a list or row.";
      return qfalse;
   }

   SchemaInfo schemaInfo;

   bool retVal = m_schemaUtils->registerSchema(subject, schema, schemaInfo);
   if (retVal) {
      retList->clear(listVlen);
      addIntegerColToEXTqlist(retList.get(), "Id");
      addCharacterColToEXTqlist(retList.get(), maxcharlen, "Schema");

      qlong numLin = retList->insertRow();
      intToEXTqlist(numLin, 1, schemaInfo.schemaId, retList.get());
      stringToEXTqlist(numLin, 2, schemaInfo.schemaStr, retList.get());
      ECOsetParameterChanged(pEci, 3);
   }
   else {
      m_errorMessage = m_schemaUtils->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}
