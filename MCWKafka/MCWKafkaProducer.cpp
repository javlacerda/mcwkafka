// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaProducer.cpp - Omnis class that binds the Omnis code with the librdkafka code.

#include "KafkaProducer.h"
#include "MCWKafkaProducer.h"
#include "MCWKafka.h"
#include "Utils.h"

// Constructor
MCWKafkaProducer::MCWKafkaProducer(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaProducer(std::make_shared<KafkaProducer>())
{
}

// Constructor
MCWKafkaProducer::MCWKafkaProducer(qobjinst pObjPtr, const MCWKafkaProducer *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

// Helper method for the copy process
void MCWKafkaProducer::setObject(qobjinst pObjPtr, const MCWKafkaProducer *sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaProducer = sourceObject->m_kafkaProducer;
}

// Destrutor
MCWKafkaProducer::~MCWKafkaProducer()
{
}

// Entry point for calling the class methods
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
   case cSetPropertyFunction:
      rtnCode = setProperty(pEci);
      break;
   case cSetTransactionalIdFunction:
      rtnCode = setTransactionalId(pEci);
      break;
   case cBeginTransactionFunction:
      rtnCode = beginTransaction();
      break;
   case cCommitTransactionFunction:
      rtnCode = commitTransaction();
      break;
   case cAbortTransactionFunction:
      rtnCode = abortTransaction();
      break;
   case cConnectFunction:
      rtnCode = connect();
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

// Sets the broker url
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

// Sets the topic name
qbool MCWKafkaProducer::setTopic(EXTCompInfo *pEci)
{
   std::string topic;
   if (!getStringFromEXTCompInfo(pEci, 1, topic)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   if (!m_kafkaProducer->setTopic(topic)) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
      return qfalse;
   }

   return qtrue;
}

// Sets the timeout value
qbool MCWKafkaProducer::setTimeout(EXTCompInfo *pEci)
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

   m_kafkaProducer->setTimeout(timeout);
   return qtrue;
}

// Sets a property value in the producer objet
qbool MCWKafkaProducer::setProperty(EXTCompInfo *pEci)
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

   m_kafkaProducer->setProperty(property, value);
   return qtrue;
}

// Produces and sends one message
qbool MCWKafkaProducer::produce(EXTCompInfo *pEci)
{
   KafkaMessage message;

   if (!getStringFromEXTCompInfo(pEci, 1, message.payload)) {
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
         KafkaMessageHeader header;
         getStringFromEXTqlist(row, 1, omnisList.get(), header.name);
         getStringFromEXTqlist(row, 2, omnisList.get(), header.value);
         message.headers.push_back(header);
      }
   }

   std::vector<KafkaMessage> lstMessages = { message };
   bool retCode = m_kafkaProducer->produce(lstMessages);
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }
   else {
      std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 5, false));
      if (retList) {
         retList->clear(listVlen);
         addInteger64ColToEXTqlist(retList.get(), "Offset");
         addIntegerColToEXTqlist(retList.get(), "Partition");
         addDateTimeColToEXTqlist(retList.get(), "Timestamp");

         qlong numLin = retList->insertRow();
         longToEXTqlist(numLin, 1, lstMessages[0].resultOffset, retList.get());
         intToEXTqlist(numLin, 2, lstMessages[0].resultPartition, retList.get());
         if (lstMessages[0].timestamp >= 0) {   // -1 = timestamp not available: leave the cell empty
            dateTimeToEXTqlist(numLin, 3, std::chrono::milliseconds(lstMessages[0].timestamp), retList.get());
         }
         ECOsetParameterChanged(pEci, 5);
      }
   }

   return retCode ? qtrue : qfalse;
}

// Produces and sends various messages
qbool MCWKafkaProducer::produceFromList(EXTCompInfo *pEci)
{
   std::unique_ptr<EXTqlist> omnisList(getListFromEXTCompInfo(pEci, 1, false));
   if (!omnisList) {
      m_errorMessage = "It was not possible to access the parameter number 1 or it is not a list.";
      return qfalse;
   }

   if (omnisList->colCnt() < 7) {
      m_errorMessage = "The destination list must have, at least, seven columns.";
      return qfalse;
   }

   std::vector<KafkaMessage> lstMessages;
   lstMessages.reserve(omnisList->rowCnt());

   for (qlong row = 1; row <= omnisList->rowCnt(); ++row) {
      KafkaMessage message;
      getStringFromEXTqlist(row, 1, omnisList.get(), message.payload);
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
            KafkaMessageHeader header;
            getStringFromEXTqlist(headerRow, 1, headersList.get(), header.name);
            getStringFromEXTqlist(headerRow, 2, headersList.get(), header.value);
            message.headers.push_back(header);
         }
      }

      lstMessages.push_back(message);
   }

   bool retCode = m_kafkaProducer->produce(lstMessages);
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   for (size_t i = 0; i < lstMessages.size(); ++i) {
      qlong numLine = static_cast<qlong>(i + 1);
      boolToEXTqlist(numLine, 5, lstMessages[i].delivered, omnisList.get());
      longToEXTqlist(numLine, 6, lstMessages[i].resultOffset, omnisList.get());
      intToEXTqlist(numLine, 7, lstMessages[i].resultPartition, omnisList.get());
   }

   ECOsetParameterChanged(pEci, 1);
   return retCode ? qtrue : qfalse;
}

// Returns the error message of the last operation
void MCWKafkaProducer::getErrorMessage(EXTCompInfo *pEci) const
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

// Connects to the broker(s)
qbool MCWKafkaProducer::connect()
{
   bool retCode = m_kafkaProducer->connect();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Disconnects from the broker(s)
void MCWKafkaProducer::disconnect()
{
   m_kafkaProducer->disconnect();
}

// Sets the transaction Id
qbool MCWKafkaProducer::setTransactionalId(EXTCompInfo *pEci)
{
   std::string transactionalId;
   if (!getStringFromEXTCompInfo(pEci, 1, transactionalId)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setTransactionalId(transactionalId);
   return qtrue;
}

// Begins the transaction
qbool MCWKafkaProducer::beginTransaction()
{
   bool retCode = m_kafkaProducer->beginTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Finishes the transaction
qbool MCWKafkaProducer::commitTransaction()
{
   bool retCode = m_kafkaProducer->commitTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Cancels the transaction
qbool MCWKafkaProducer::abortTransaction()
{
   bool retCode = m_kafkaProducer->abortTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}
