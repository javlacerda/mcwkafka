// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// DLL Entry point

#ifndef _MCW_KAFKA_H_
#define _MCW_KAFKA_H_

#include <extcomp.he>

const qshort cLibResName = 1000;

const qshort cObject_KafkaProducer = 1;
const qshort cObject_KafkaConsumer = 2;
const qshort cObject_KafkaAvroProducer = 3;
const qshort cObject_KafkaAvroConsumer = 4;
const qshort cObject_KafkaUtils = 5;
const qshort cObject_SchemaUtils = 6;

const qlong cSetBrokerFunction = 1;
const qlong cSetTopicFunction = 2;
const qlong cProduceFunction = 3;
const qlong cProduceFromListFunction = 4;
const qlong cSetGroupIdFunction = 5;
const qlong cConsumeFunction = 6;
const qlong cCommitFunction = 7;
const qlong cSetTimeoutFunction = 8;
const qlong cSetPropertyFunction = 9;
const qlong cConnectFunction = 12;
const qlong cDisconnectFunction = 13;
const qlong cSetPartitionFunction = 15;
const qlong cSetSchemaRegistryUrlFunction = 16;
const qlong cSetSchemaFunction = 17;
const qlong cSetClientIdFunction = 18;
const qlong cGetTopicsFunction = 19;
const qlong cGetErrorMessageFunction = 20;
const qlong cSetIncludeInternalTopicsFunction = 21;
const qlong cSetSchemaRegistryCredentialsFunction = 22;
const qlong cGetSubjectsFunction = 23;
const qlong cGetSchemaBySubjectFunction = 24;
const qlong cGetSchemaByIdFunction = 25;
const qlong cRegisterSchemaFunction = 26;

const qlong cSetTransactionalIdFunction = 27;
const qlong cBeginTransactionFunction = 28;
const qlong cCommitTransactionFunction = 29;
const qlong cAbortTransactionFunction = 30;

const qlong cSetKeySchemaFunction = 31;
const qlong cSetKeyAvroEnabledFunction = 32;

#endif