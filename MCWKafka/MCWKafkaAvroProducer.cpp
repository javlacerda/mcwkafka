// Prozis.Tech, S. A. 2026
// MCWAvroKafka - Omnis / Apache Kafka integration
// MCWKafkaAvroProducer.cpp - Omnis class that binds the Omnis code with the librdkafka code.

#include "KafkaAvroProducer.h"
#include "MCWKafkaAvroProducer.h"
#include "MCWKafka.h"
#include "Utils.h"

// Constructor
MCWKafkaAvroProducer::MCWKafkaAvroProducer(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaProducer(std::make_shared<KafkaAvroProducer>())
{
}

// Omnis copy
MCWKafkaAvroProducer::MCWKafkaAvroProducer(qobjinst pObjPtr, const MCWKafkaAvroProducer *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

// Helper method for the copy process
void MCWKafkaAvroProducer::setObject(qobjinst pObjPtr, const MCWKafkaAvroProducer *sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaProducer = sourceObject->m_kafkaProducer;
}

// Destrutor
MCWKafkaAvroProducer::~MCWKafkaAvroProducer()
{
}

// Entry point for calling the class methods
qbool MCWKafkaAvroProducer::methodCall(EXTCompInfo *pEci)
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
   case cSetSchemaRegistryUrlFunction:
      rtnCode = setSchemaRegistryUrl(pEci);
      break;
   case cSetSchemaFunction:
      rtnCode = setSchema(pEci);
      break;
   case cSetKeySchemaFunction:
      rtnCode = setKeySchema(pEci);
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
qbool MCWKafkaAvroProducer::setBroker(EXTCompInfo *pEci)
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
qbool MCWKafkaAvroProducer::setTopic(EXTCompInfo *pEci)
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

// Sets the Schema Registry URL and, optionally, its credentials
qbool MCWKafkaAvroProducer::setSchemaRegistryUrl(EXTCompInfo *pEci)
{
   std::string schemaRegistryUrl;
   if (!getStringFromEXTCompInfo(pEci, 1, schemaRegistryUrl)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   std::string user;
   getStringFromEXTCompInfo(pEci, 2, user, true);

   std::string password;
   getStringFromEXTCompInfo(pEci, 3, password, true);

   m_kafkaProducer->setSchemaRegistryUrl(schemaRegistryUrl, user, password);
   return qtrue;
}

// Sets the Schema
qbool MCWKafkaAvroProducer::setSchema(EXTCompInfo *pEci)
{
   std::string schema;
   if (!getStringFromEXTCompInfo(pEci, 1, schema)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setSchema(schema);
   return qtrue;
}

// Sets the Avro schema used to serialise the message key
qbool MCWKafkaAvroProducer::setKeySchema(EXTCompInfo *pEci)
{
   std::string keySchema;
   if (!getStringFromEXTCompInfo(pEci, 1, keySchema)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaProducer->setKeySchema(keySchema);
   return qtrue;
}

// Sets the timeout value
qbool MCWKafkaAvroProducer::setTimeout(EXTCompInfo *pEci)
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
qbool MCWKafkaAvroProducer::setProperty(EXTCompInfo *pEci)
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

   m_kafkaProducer->setKafkaProperty(property, value);
   return qtrue;
}

// Produces and sends one message
qbool MCWKafkaAvroProducer::produce(EXTCompInfo *pEci)
{
   KafkaAvroJsonMessage message;

   if (!getStringFromEXTCompInfo(pEci, 1, message.jsonPayload)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   getStringFromEXTCompInfo(pEci, 2, message.key, true);
   getIntFromEXTCompInfo(pEci, 3, message.partition, true);

   std::unique_ptr<EXTqlist> headersLst(getListFromEXTCompInfo(pEci, 4, false));
   if (headersLst) {
      if (headersLst->colCnt() != 2) {
         m_errorMessage = "The headers list must have two columns.";
         return qfalse;
      }

      message.headers.reserve(headersLst->rowCnt());
      for (qlong row = 1; row <= headersLst->rowCnt(); ++row) {
         KafkaMessageHeader header;
         getStringFromEXTqlist(row, 1, headersLst.get(), header.name);
         getStringFromEXTqlist(row, 2, headersLst.get(), header.value);
         message.headers.push_back(header);
      }
   }

   std::vector<KafkaAvroJsonMessage> lstMessages = { message };
   bool retCode = m_kafkaProducer->produce(lstMessages);
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }
   else {
      std::unique_ptr<EXTqlist> retLst(getListFromEXTCompInfo(pEci, 5, false));
      if (retLst) {
         retLst->clear(listVlen);
         addInteger64ColToEXTqlist(retLst.get(), "Offset");
         addIntegerColToEXTqlist(retLst.get(), "Partition");
         addDateTimeColToEXTqlist(retLst.get(), "Timestamp");

         qlong numLin = retLst->insertRow();
         longToEXTqlist(numLin, 1, lstMessages[0].resultOffset, retLst.get());
         intToEXTqlist(numLin, 2, lstMessages[0].resultPartition, retLst.get());
         if (lstMessages[0].timestamp >= 0) {   // -1 = timestamp not available: leave the cell empty
            dateTimeToEXTqlist(numLin, 3, std::chrono::milliseconds(lstMessages[0].timestamp), retLst.get());
         }
         ECOsetParameterChanged(pEci, 5);
      }
   }

   return retCode ? qtrue : qfalse;
}

// Produces and sends various messages
qbool MCWKafkaAvroProducer::produceFromList(EXTCompInfo *pEci)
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

   std::vector<KafkaAvroJsonMessage> lstMessages;
   lstMessages.reserve(omnisList->rowCnt());

   for (qlong row = 1; row <= omnisList->rowCnt(); ++row) {
      KafkaAvroJsonMessage message;
      getStringFromEXTqlist(row, 1, omnisList.get(), message.jsonPayload);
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
void MCWKafkaAvroProducer::getErrorMessage(EXTCompInfo *pEci) const
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

// Connects to the broker(s)
qbool MCWKafkaAvroProducer::connect()
{
   bool retCode = m_kafkaProducer->connect();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Disconnects from the broker(s)
void MCWKafkaAvroProducer::disconnect()
{
   m_kafkaProducer->disconnect();
}

// Sets the transaction Id
qbool MCWKafkaAvroProducer::setTransactionalId(EXTCompInfo *pEci)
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
qbool MCWKafkaAvroProducer::beginTransaction()
{
   bool retCode = m_kafkaProducer->beginTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Finishes the transaction
qbool MCWKafkaAvroProducer::commitTransaction()
{
   bool retCode = m_kafkaProducer->commitTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Cancels the transaction
qbool MCWKafkaAvroProducer::abortTransaction()
{
   bool retCode = m_kafkaProducer->abortTransaction();
   if (!retCode) {
      m_errorMessage = m_kafkaProducer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}
