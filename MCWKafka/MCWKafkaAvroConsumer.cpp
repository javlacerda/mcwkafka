// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// MCWKafkaAvroConsumer.cpp - Omnis class that binds the Omnis code with the librdkafka code.

#include "MCWKafkaAvroConsumer.h"
#include "MCWKafka.h"
#include "Utils.h"

// Constructor
MCWKafkaAvroConsumer::MCWKafkaAvroConsumer(qobjinst pObjPtr) :
   m_objPtr(pObjPtr),
   m_kafkaConsumer(new KafkaAvroConsumer())
{
}

// Copy constructor
MCWKafkaAvroConsumer::MCWKafkaAvroConsumer(qobjinst pObjPtr, const MCWKafkaAvroConsumer *sourceObject)
{
   setObject(pObjPtr, sourceObject);
}

// Helper method for the copy process
void MCWKafkaAvroConsumer::setObject(qobjinst pObjPtr, const MCWKafkaAvroConsumer *sourceObject)
{
   m_objPtr = pObjPtr;
   m_errorMessage = sourceObject->m_errorMessage;
   m_kafkaConsumer = sourceObject->m_kafkaConsumer;
}

// Destructor
MCWKafkaAvroConsumer::~MCWKafkaAvroConsumer()
{
}

// Entry point for calling the class methods
qbool MCWKafkaAvroConsumer::methodCall(EXTCompInfo *pEci)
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
   case cSetGroupIdFunction:
      rtnCode = setGroupId(pEci);
      break;
   case cSetClientIdFunction:
      rtnCode = setClientId(pEci);
      break;
   case cSetPartitionFunction:
      rtnCode = setPartition(pEci);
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
   case cSetKeyAvroEnabledFunction:
      rtnCode = setKeyAvroEnabled(pEci);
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
   }

   EXTfldval rtnVal;
   boolToEXTfldval(rtnCode, rtnVal);
   ECOaddParam(pEci, &rtnVal);
   return rtnCode;
}

// Return the error message of the last operation
void MCWKafkaAvroConsumer::getErrorMessage(EXTCompInfo *pEci) const
{
   EXTfldval result;
   stringToEXTfldval(m_errorMessage, result);
   ECOaddParam(pEci, &result);
}

// Sets the broker url
qbool MCWKafkaAvroConsumer::setBroker(EXTCompInfo *pEci)
{
   std::string broker;
   if (!getStringFromEXTCompInfo(pEci, 1, broker)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setBroker(broker);
   return qtrue;
}

// Sets the topic name
qbool MCWKafkaAvroConsumer::setTopic(EXTCompInfo *pEci)
{
   std::string topic;
   if (!getStringFromEXTCompInfo(pEci, 1, topic)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   // Only applied by connect(): changing it while connected would have no effect
   if (m_kafkaConsumer->isConnected()) {
      m_errorMessage = "The topic cannot be changed while connected. Call $disconnect() first.";
      return qfalse;
   }

   m_kafkaConsumer->setTopic(topic);
   return qtrue;
}

// Sets the Schema Registry URL and, optionally, its credentials
qbool MCWKafkaAvroConsumer::setSchemaRegistryUrl(EXTCompInfo *pEci)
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

   m_kafkaConsumer->setSchemaRegistryUrl(schemaRegistryUrl, user, password);
   return qtrue;
}

// Sets the group-id property
qbool MCWKafkaAvroConsumer::setGroupId(EXTCompInfo *pEci)
{
   std::string groupId;
   if (!getStringFromEXTCompInfo(pEci, 1, groupId)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   // Only applied by connect(): changing it while connected would have no effect
   if (m_kafkaConsumer->isConnected()) {
      m_errorMessage = "The group ID cannot be changed while connected. Call $disconnect() first.";
      return qfalse;
   }

   m_kafkaConsumer->setGroupId(groupId);
   return qtrue;
}

// Sets the client-id property
qbool MCWKafkaAvroConsumer::setClientId(EXTCompInfo *pEci)
{
   std::string clientId;
   if (!getStringFromEXTCompInfo(pEci, 1, clientId)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   // Only applied by connect(): changing it while connected would have no effect
   if (m_kafkaConsumer->isConnected()) {
      m_errorMessage = "The client ID cannot be changed while connected. Call $disconnect() first.";
      return qfalse;
   }

   m_kafkaConsumer->setClientId(clientId);
   return qtrue;
}

// Sets the timeout value
qbool MCWKafkaAvroConsumer::setTimeout(EXTCompInfo *pEci)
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

   m_kafkaConsumer->setTimeout(timeout);
   return qtrue;
}

// Sets a property value in the producer objet
qbool MCWKafkaAvroConsumer::setProperty(EXTCompInfo *pEci)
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

   m_kafkaConsumer->setKafkaProperty(property, value);
   return qtrue;
}

// Sets the partition property.
qbool MCWKafkaAvroConsumer::setPartition(EXTCompInfo *pEci)
{
   int partition;
   if (!getIntFromEXTCompInfo(pEci, 1, partition)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   // Only applied by connect(): changing it while connected would have no effect
   if (m_kafkaConsumer->isConnected()) {
      m_errorMessage = "The partition cannot be changed while connected. Call $disconnect() first.";
      return qfalse;
   }

   m_kafkaConsumer->setPartition(partition);
   return qtrue;
}

// Enables/disables Avro-decoding of the message key
qbool MCWKafkaAvroConsumer::setKeyAvroEnabled(EXTCompInfo *pEci)
{
   bool keyAvroEnabled;
   if (!getBoolFromEXTCompInfo(pEci, 1, keyAvroEnabled)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   m_kafkaConsumer->setKeyAvroEnabled(keyAvroEnabled);
   return qtrue;
}

// Consumes one message
qbool MCWKafkaAvroConsumer::consume(EXTCompInfo *pEci)
{
   int maxMessages;
   if (!getIntFromEXTCompInfo(pEci, 1, maxMessages)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   int timeoutMs;
   if (!getIntFromEXTCompInfo(pEci, 2, timeoutMs)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   std::unique_ptr<EXTqlist> retList(getListFromEXTCompInfo(pEci, 3, false));
   if (!retList) {
      m_errorMessage = "It was not possible to access the parameter number 3 or it is not a list.";
      return qfalse;
   }

   retList->clear(listVlen);
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Topic");
   addInteger64ColToEXTqlist(retList.get(), "Offset");
   addIntegerColToEXTqlist(retList.get(), "Partition");
   addDateTimeColToEXTqlist(retList.get(), "Timestamp");
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Key");
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Message");
   addEXTqlistColToEXTqlist(retList.get(), "Headers");
   addCharacterColToEXTqlist(retList.get(), maxcharlen, "Error");

   std::vector<KafkaAvroConsumedMessage> consumedMessages;

   bool retVal = m_kafkaConsumer->consume(maxMessages, timeoutMs, consumedMessages);
   if (!retVal) {
      m_errorMessage = m_kafkaConsumer->getErrorMessage();
   }

   // The list is always filled, even on error: these messages were already
   // read from Kafka and their offsets may already be committed.
   // Messages that could not be deserialized have an empty Message and the
   // reason in the Error column.
   for (const auto &message : consumedMessages) {
      qlong numLin = retList->insertRow();
      stringToEXTqlist(numLin, 1, message.topic, retList.get());
      longToEXTqlist(numLin, 2, message.offset, retList.get());
      intToEXTqlist(numLin, 3, message.partition, retList.get());
      if (message.timestamp >= 0) {   // -1 = timestamp not available: leave the cell empty
         dateTimeToEXTqlist(numLin, 4, std::chrono::milliseconds(message.timestamp), retList.get());
      }
      stringToEXTqlist(numLin, 5, message.key, retList.get());
      stringToEXTqlist(numLin, 6, message.jsonPayload, retList.get());

      if (message.headers.size() > 0) {
         std::unique_ptr<EXTqlist> headerList(new EXTqlist(listVlen));
         addCharacterColToEXTqlist(headerList.get(), maxcharlen, "Name");
         addCharacterColToEXTqlist(headerList.get(), maxcharlen, "Value");

         for (const auto &header : message.headers) {
            qlong numLinHeader = headerList->insertRow();
            stringToEXTqlist(numLinHeader, 1, header.name, headerList.get());
            stringToEXTqlist(numLinHeader, 2, header.value, headerList.get());
         }

         listToEXTqlist(numLin, 7, headerList.get(), retList.get(), true);
      }

      stringToEXTqlist(numLin, 8, message.error, retList.get());
   }
   ECOsetParameterChanged(pEci, 3);

   return retVal ? qtrue : qfalse;
}

// Commits the last message consumed
qbool MCWKafkaAvroConsumer::commit(EXTCompInfo *pEci)
{
   std::string topic;
   if (!getStringFromEXTCompInfo(pEci, 1, topic)) {
      m_errorMessage = "It was not possible to access the parameter number 1.";
      return qfalse;
   }

   int partition;
   if (!getIntFromEXTCompInfo(pEci, 2, partition)) {
      m_errorMessage = "It was not possible to access the parameter number 2.";
      return qfalse;
   }

   int64_t offset;
   if (!getInt64FromEXTCompInfo(pEci, 3, offset)) {
      m_errorMessage = "It was not possible to access the parameter number 3.";
      return qfalse;
   }

   std::vector<KafkaCommitOffset> offsets = { { topic, partition, offset } };
   bool retVal = m_kafkaConsumer->commitSync(offsets);
   if (!retVal) {
      m_errorMessage = m_kafkaConsumer->getErrorMessage();
   }

   return retVal ? qtrue : qfalse;
}

// Connects to the broker(s)
qbool MCWKafkaAvroConsumer::connect()
{
   bool retCode = m_kafkaConsumer->connect();
   if (!retCode) {
      m_errorMessage = m_kafkaConsumer->getErrorMessage();
   }

   return retCode ? qtrue : qfalse;
}

// Disconnects from the broker(s)
void MCWKafkaAvroConsumer::disconnect()
{
   m_kafkaConsumer->disconnect();
}
