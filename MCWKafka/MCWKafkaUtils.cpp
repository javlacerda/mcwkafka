// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaUtils.cpp - Omnis class that binds the Omnis code with the librdkafka code.

#include "KafkaUtils.h"
#include "MCWKafkaUtils.h"
#include "MCWKafka.h"
#include "Utils.h"

// Constructor
MCWKafkaUtils::MCWKafkaUtils(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaUtils(std::make_shared<KafkaUtils>())
{
}

// Omnis copy constructor
MCWKafkaUtils::MCWKafkaUtils(qobjinst pObjPtr, const MCWKafkaUtils *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

// Helper method for the copy process
void MCWKafkaUtils::setObject(qobjinst pObjPtr, const MCWKafkaUtils * sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaUtils = sourceObject->m_kafkaUtils;
}

// Destrutor
MCWKafkaUtils::~MCWKafkaUtils()
{
}

// Entry point for calling the class methods
qbool MCWKafkaUtils::methodCall(EXTCompInfo * pEci)
{
   qlong funcId = ECOgetId(pEci);

   if (funcId == cGetErrorMessageFunction) {
      getErrorMessage(pEci);
      return qtrue;
   }

   qbool rtnCode = qfalse;
   m_errorMessage = "";

   switch (funcId) {
   case cSetBrokerFunction:
      rtnCode = setBroker(pEci);
      break;
   case cSetTimeoutFunction:
      rtnCode = setTimeout(pEci);
      break;
   case cSetIncludeInternalTopicsFunction:
      rtnCode = setIncludeInternalTopics(pEci);
      break;
   case cSetPropertyFunction:
      rtnCode = setProperty(pEci);
      break;
   case cConnectFunction:
      rtnCode = connect();
      break;
   case cDisconnectFunction:
      disconnect();
      rtnCode = qtrue;
      break;
   case cGetTopicsFunction:
      rtnCode = getTopics(pEci);
      break;
   }

   EXTfldval rtnVal;
   boolToEXTfldval((rtnCode == qtrue), rtnVal);
   ECOaddParam(pEci, &rtnVal);
   return rtnCode;
}

/*
** Sets the broker url
*/
qbool MCWKafkaUtils::setBroker(EXTCompInfo * pEci)
{
   std::string broker;
   if (!getStringFromEXTCompInfo(pEci, 1, broker)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaUtils->setBroker(broker);
   return qtrue;
}

// Sets the timeout value
qbool MCWKafkaUtils::setTimeout(EXTCompInfo * pEci)
{
   int timeout;
   if (!getIntFromEXTCompInfo(pEci, 1, timeout)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   if (timeout <= 0) {
      m_errorMessage = "The timeout must be greater than zero.";
      return qfalse;
   }

   m_kafkaUtils->setTimeout(timeout);
   return qtrue;
}

// Sets the falgs for including or not internal topics
qbool MCWKafkaUtils::setIncludeInternalTopics(EXTCompInfo *pEci)
{
   bool includeInternalTopics;
   if (!getBoolFromEXTCompInfo(pEci, 1, includeInternalTopics)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaUtils->setIncludeInternalTopics(includeInternalTopics);
   return qtrue;
}


// Sets a property value in the producer objet
qbool MCWKafkaUtils::setProperty(EXTCompInfo * pEci)
{
   std::string property;
   std::string value;

   if (!getStringFromEXTCompInfo(pEci, 1, property)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }
   if (!getStringFromEXTCompInfo(pEci, 2, value)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   m_kafkaUtils->setProperty(property, value);
   return qtrue;
}

// Returns a list with all the topics of the broker
qbool MCWKafkaUtils::getTopics(EXTCompInfo *pEci)
{
   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 1, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 1 or it is not a list.";
      return qfalse;
   }

   retList->clear(listVlen);
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Topics");

   std::vector<std::string> topics;

   bool retVal = m_kafkaUtils->getTopics(topics);
   if (retVal) {
      for (const auto &topic : topics) {
         qlong numLin = retList->insertRow();
         stringToEXTqlist(numLin, 1, topic, retList.get());
      }
      ECOsetParameterChanged(pEci, 1);
   }
   else {
      m_errorMessage = m_kafkaUtils->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

// Returns the error message of the last operation
void MCWKafkaUtils::getErrorMessage(EXTCompInfo * pEci) const
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

// Connects to the broker(s)
qbool MCWKafkaUtils::connect()
{
   bool retCode = m_kafkaUtils->connect();
   if (!retCode) {
      m_errorMessage = m_kafkaUtils->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Disconnects from the broker(s)
void MCWKafkaUtils::disconnect()
{
   m_kafkaUtils->disconnect();
}
