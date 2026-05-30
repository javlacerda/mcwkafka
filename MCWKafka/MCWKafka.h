#ifndef _MCW_KAFKA_H_
#define _MCW_KAFKA_H_

#include <extcomp.he>

const qshort cLibResName = 1000;

const qshort cObject_KafkaProducer = 1;
const qshort cObject_KafkaConsumer = 2;

const qlong cSetBrokerFunction = 1;
const qlong cSetTopicFunction = 2;
const qlong cProduceFunction = 3;
const qlong cProduceFromListFunction = 4;
const qlong cSetGroupIdFunction = 5;
const qlong cConsumeFunction = 6;
const qlong cCommitFunction = 7;
const qlong cSetTimeoutFunction = 8;
const qlong cSetConfigFunction = 9;
const qlong cConnectFunction = 12;
const qlong cDisconnectFunction = 13;

const qlong cGetErrorMessageFunction = 20;

#endif