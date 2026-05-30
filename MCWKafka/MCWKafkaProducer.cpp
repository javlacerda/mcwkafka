/*
** MCWKafka - Omnis / Apache Kafka integration
** MCWKafkaProducer.cpp - Omnis class that binds the Omnis code with the librdkafka code.
*/

//#include <map>

#include "MCWKafkaProducer.h"
#include "MCWKafka.h"
#include "Utils.h"

/*
** Constructor
*/
MCWKafkaProducer::MCWKafkaProducer(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaProducer(new CKafkaProducer())
{
}

/*
** Destructor
*/
MCWKafkaProducer::MCWKafkaProducer(qobjinst pObjPtr, const MCWKafkaProducer *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

/*
** Helper method for the copy process
*/
void MCWKafkaProducer::setObject(qobjinst pObjPtr, const MCWKafkaProducer *sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaProducer = sourceObject->m_kafkaProducer;
}

/*
** Destrutor
*/
MCWKafkaProducer::~MCWKafkaProducer()
{
}

/*
** Entry point for calling the class methods
*/
qbool MCWKafkaProducer::methodCall(EXTCompInfo *pEci)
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
      case cSetTopicFunction:
         rtnCode = setTopic(pEci);
         break;
      case cProduceFunction:
         rtnCode = produce(pEci);
         break;
      case cProduceFromListFunction:
         rtnCode = produceFromList(pEci);
         break;
      case cSetTimeoutFunction:
         rtnCode = setTimeout(pEci);
         break;
      case cSetConfigFunction:
         rtnCode = setConfig(pEci);
         break;
      case cConnectFunction:
         rtnCode = connect(pEci);
         break;
      case cDisconnectFunction:
         disconnect();
         rtnCode = qtrue;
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
qbool MCWKafkaProducer::setBroker(EXTCompInfo *pEci)
{
   std::string broker;
   if (!getStringFromEXTCompInfo(pEci, 1, broker)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setBroker(broker);
   return qtrue;
}

/*
** Sets the topic name
*/
qbool MCWKafkaProducer::setTopic(EXTCompInfo *pEci)
{
   std::string topic;
   if (!getStringFromEXTCompInfo(pEci, 1, topic)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setTopic(topic);
   return qtrue;
}

/*
** Sets the timeout value
*/
qbool MCWKafkaProducer::setTimeout(EXTCompInfo *pEci)
{
   int timeout;
   if (!getIntFromEXTCompInfo(pEci, 1, timeout)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setTimeout(timeout);
   return qtrue;
}

/*
** Sets a config value in the producer objet
*/
qbool MCWKafkaProducer::setConfig(EXTCompInfo *pEci)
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

   m_kafkaProducer->setConfig(property, value);
   return qtrue;
}

/*
** Produces and sends one message
*/
qbool MCWKafkaProducer::produce(EXTCompInfo *pEci)
{
   EKafkaProducerMessage message;

   if (!getStringFromEXTCompInfo(pEci, 1, message.message)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   getStringFromEXTCompInfo(pEci, 2, message.key, true);
   getIntFromEXTCompInfo(pEci, 3, message.partition, true);

   std::unique_ptr<EXTqlist> omnisList(getListFromEXTCompInfo(pEci, 4, false));
   if (omnisList) {
      if (omnisList->colCnt() != 2) {
         m_errorMessage = "The headers list must have two columns.";
         return qfalse;
      }

      message.headers.reserve(omnisList->rowCnt());
      for (qlong row = 1; row <= omnisList->rowCnt(); ++row) {
         EKafkaProducerMessageHeader header;
         getStringFromEXTqlist(row, 1, omnisList.get(), header.name);
         getStringFromEXTqlist(row, 2, omnisList.get(), header.value);
         message.headers.push_back(header);
      }
   }

   std::vector<EKafkaProducerMessage> lstMessages = { message };
   bool retCode = m_kafkaProducer->produce(lstMessages);
   if (!retCode)
      m_errorMessage = m_kafkaProducer->getErrorMessage();

   return retCode ? qtrue : qfalse;
}

/*
** Produces and sends various messages
*/
qbool MCWKafkaProducer::produceFromList(EXTCompInfo *pEci)
{
   std::unique_ptr<EXTqlist> omnisList(getListFromEXTCompInfo(pEci, 1, false));
   if (!omnisList) {
      m_errorMessage = "It was not possible to access the parameter number 1 or it is not a list.";
      return qfalse;
   }

   if (omnisList->colCnt() != 5) {
      m_errorMessage = "The destination list must have five columns.";
      return qfalse;
   }

   std::vector<EKafkaProducerMessage> lstMessages;
   lstMessages.reserve(omnisList->rowCnt());

   for (qlong row = 1; row <= omnisList->rowCnt(); ++row) {
      EKafkaProducerMessage message;
      getStringFromEXTqlist(row, 1, omnisList.get(), message.message);
      getStringFromEXTqlist(row, 2, omnisList.get(), message.key);
      getIntFromEXTqlist(row, 3, omnisList.get(), message.partition);

      std::unique_ptr<EXTqlist> headersList(getListFromEXTqlist(row, 4, omnisList.get(), false));
      if (headersList.get() != nullptr && headersList->colCnt() != 0) {
         if (headersList->colCnt() != 2) {
            m_errorMessage = "The headers list must have two columns.";
            return qfalse;
         }

         message.headers.reserve(headersList->rowCnt());
         for (qlong headerRow = 1; headerRow <= headersList->rowCnt(); ++headerRow) {
            EKafkaProducerMessageHeader header;
            getStringFromEXTqlist(headerRow, 1, headersList.get(), header.name);
            getStringFromEXTqlist(headerRow, 2, headersList.get(), header.value);
            message.headers.push_back(header);
         }
      }

      lstMessages.push_back(message);
   }

   bool retCode = m_kafkaProducer->produce(lstMessages);
   if (!retCode)
      m_errorMessage = m_kafkaProducer->getErrorMessage();

   for (size_t i = 0; i < lstMessages.size(); ++i) 
      boolToEXTqlist(static_cast<qlong>(i + 1), 5, lstMessages[i].sent, omnisList.get());

   ECOsetParameterChanged(pEci, 1);
   return retCode ? qtrue : qfalse;
}

/*
** Returns the error message of the last operation
*/
void MCWKafkaProducer::getErrorMessage(EXTCompInfo *pEci)
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

/*
** Connects to the broker(s)
*/
qbool MCWKafkaProducer::connect(EXTCompInfo *pEci)
{
   std::map<std::string, std::string> kafkaConfig;

   std::unique_ptr<EXTqlist> omnisList(getListFromEXTCompInfo(pEci, 1, false));
   if (omnisList) {
      if (omnisList->colCnt() != 2) {
         m_errorMessage = "The consiguration list must have two columns.";
         return qfalse;
      }

      for (int row = 1; row <= omnisList->rowCnt(); ++row) {
         std::string configProperty;
         std::string configValue;
         getStringFromEXTqlist(row, 1, omnisList.get(), configProperty);
         getStringFromEXTqlist(row, 2, omnisList.get(), configValue);
         kafkaConfig[configProperty] = configValue;
      }
   }

   bool retCode = m_kafkaProducer->connect(kafkaConfig);
   if (!retCode)
      m_errorMessage = m_kafkaProducer->getErrorMessage();

   return retCode ? qtrue : qfalse;
}

/*
** Disconnects from the broker(s)
*/
void MCWKafkaProducer::disconnect()
{
   m_kafkaProducer->disconnect();
}
