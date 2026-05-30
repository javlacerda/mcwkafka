/*
** MCWKafka - Omnis / Apache Kafka integration
** MCWKafkaConsumer.cpp - Omnis class that binds the Omnis code with the librdkafka code.
*/

#include "MCWKafkaConsumer.h"
#include "MCWKafka.h"
#include "Utils.h"

/*
** Constructor
*/
MCWKafkaConsumer::MCWKafkaConsumer(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaConsumer(new CKafkaConsumer())
{
}

/*
** Copy constructor
*/
MCWKafkaConsumer::MCWKafkaConsumer(qobjinst pObjPtr, const MCWKafkaConsumer *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

/*
** Helper method for the copy process
*/
void MCWKafkaConsumer::setObject(qobjinst pObjPtr, const MCWKafkaConsumer *sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaConsumer = sourceObject->m_kafkaConsumer;
}

/*
** Destructor
*/
MCWKafkaConsumer::~MCWKafkaConsumer()
{
}

/*
** Entry point for calling the class methods
*/
qbool MCWKafkaConsumer::methodCall(EXTCompInfo *pEci)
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
      case cSetGroupIdFunction:
         rtnCode = setGroupId(pEci);
         break;
      case cConsumeFunction:
         rtnCode = consume(pEci);
         break;
      case cCommitFunction:
         rtnCode = commit(pEci);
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
   boolToEXTfldval(rtnCode, rtnVal);
   ECOaddParam(pEci, &rtnVal);
   return rtnCode;
}

/*
** Return the error message of the last operation
*/
void MCWKafkaConsumer::getErrorMessage(EXTCompInfo *pEci)
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

/*
** Sets the broker url
*/
qbool MCWKafkaConsumer::setBroker(EXTCompInfo *pEci)
{
   std::string broker;
   if (!getStringFromEXTCompInfo(pEci, 1, broker)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setBroker(broker);
   return qtrue;
}

/*
** Sets the topic name
*/
qbool MCWKafkaConsumer::setTopic(EXTCompInfo *pEci)
{
   std::string topic;
   if (!getStringFromEXTCompInfo(pEci, 1, topic)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setTopic(topic);
   return qtrue;
}

/*
** Sets the group-id property
*/
qbool MCWKafkaConsumer::setGroupId(EXTCompInfo *pEci)
{
   std::string groupId;
   if (!getStringFromEXTCompInfo(pEci, 1, groupId)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setGroupId(groupId);
   return qtrue;
}

/*
** Sets the timeout value
*/
qbool MCWKafkaConsumer::setTimeout(EXTCompInfo *pEci)
{
   int timeout;
   if (!getIntFromEXTCompInfo(pEci, 1, timeout)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setTimeout(timeout);
   return qtrue;
}

/*
** Sets a config value in the producer objet
*/
qbool MCWKafkaConsumer::setConfig(EXTCompInfo *pEci)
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

   m_kafkaConsumer->setConfig(property, value);
   return qtrue;
}

/*
** Consumes one message
*/
qbool MCWKafkaConsumer::consume(EXTCompInfo *pEci)
{
   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 1, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 1 or it is not a list.";
      return qfalse;
   }
   
   retList->clear(listVlen);
   addInteger64ColToEXTqlist(retList.get(), "Offset");
   addIntegerColToEXTqlist(retList.get(), "Partition");
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Key");
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Message");
   addEXTqlistColToEXTqlist(retList.get(), "Headers");

   EKafkaConsumerMessage consumerMessage;
   bool timeout = false;
   
   bool retVal = m_kafkaConsumer->consume(consumerMessage, timeout);
   if (retVal) {
      if (!timeout) {
         qlong numLin = retList->insertRow();

         longToEXTqlist(numLin, 1, consumerMessage.offset, retList.get());
         intToEXTqlist(numLin, 2, consumerMessage.partition, retList.get());
         stringToEXTqlist(numLin, 3, consumerMessage.key, retList.get());
         stringToEXTqlist(numLin, 4, consumerMessage.message, retList.get());

         if (consumerMessage.headers.size() > 0) {
            std::unique_ptr<EXTqlist> headerList(new EXTqlist(listVlen));
            addCharacterColToEXTqlist(headerList.get(), maxcharlen, "Name");
            addCharacterColToEXTqlist(headerList.get(), maxcharlen, "Value");

            for (const auto &header : consumerMessage.headers) {
               qlong numLinHeader = headerList->insertRow();
               stringToEXTqlist(numLinHeader, 1, header.name, headerList.get());
               stringToEXTqlist(numLinHeader, 2, header.value, headerList.get());
            }

            listToEXTqlist(numLin, 5, headerList.get(), retList.get(), true);
         }
      }
      ECOsetParameterChanged(pEci, 1);
   }
   else {
      m_errorMessage = m_kafkaConsumer->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

/*
** Commits the last message consumed
*/
qbool MCWKafkaConsumer::commit(EXTCompInfo *pEci)
{
   bool retVal = m_kafkaConsumer->commit();
   if (!retVal)
      m_errorMessage = m_kafkaConsumer->getErrorMessage();

   return retVal ? qtrue : qfalse;
}

/*
** Connects to the broker(s)
*/
qbool MCWKafkaConsumer::connect(EXTCompInfo *pEci)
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

   bool retCode = m_kafkaConsumer->connect(kafkaConfig);
   if (!retCode)
      m_errorMessage = m_kafkaConsumer->getErrorMessage();

   return retCode ? qtrue : qfalse;
}

/*
** Disconnects from the broker(s)
*/
void MCWKafkaConsumer::disconnect()
{
   m_kafkaConsumer->disconnect();
}
