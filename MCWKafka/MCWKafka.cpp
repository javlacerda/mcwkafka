// Prozis.Tech, S. A. 2026
// MCWKafka - Omnis / Apache Kafka integration
// DLL Entry point

#include "MCWKafka.h"
#include "MCWKafkaConsumer.h"
#include "MCWKafkaProducer.h"
#include "MCWKafkaAvroProducer.h"
#include "MCWKafkaAvroConsumer.h"
#include "MCWKafkaUtils.h"
#include "MCWSchemaUtils.h"

const qshort VERSION_MAJOR = 1;
const qshort VERSION_MINOR = 13;

// Global variables used in the communication with Omnis
ECOobject oKafkaObjects[] =
{
    {cObject_KafkaProducer,     2000, 0, 1001},
    {cObject_KafkaConsumer,     2001, 0, 1001},
    {cObject_KafkaAvroProducer, 2002, 0, 1001},
    {cObject_KafkaAvroConsumer, 2003, 0, 1001},
    {cObject_KafkaUtils,        2004, 0, 1001},
    {cObject_SchemaUtils,       2005, 0, 1001}
};

ECOparam paramsSetBroker[] =
{
    {7000, fftCharacter, 0, 0}
};

ECOparam paramsSetTopic[] =
{
    {7001, fftCharacter, 0, 0}
};

ECOparam paramsProduce[] =
{
    {7002, fftCharacter, 0,                  0},
    {7003, fftCharacter, EXTD_FLAG_PARAMOPT, 0},
    {7012, fftInteger,   EXTD_FLAG_PARAMOPT, 0},
    {7011, fftList,      EXTD_FLAG_PARAMOPT, 0},
    {7020, fftRow,       EXTD_FLAG_PARAMOPT, 0},
};

ECOparam paramsProduceFromList[] =
{
    {7004, fftList, EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsSetGroupId[] =
{
    {7005, fftCharacter, 0, 0}
};

ECOparam paramsSetClientId[] =
{
    {7023, fftCharacter, 0, 0}
};

ECOparam paramsConsume[] =
{
    {7013, fftInteger, 0,                    0},
    {7014, fftInteger, 0,                    0},
    {7006, fftList,    EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsCommit[] =
{
    {7015, fftCharacter, 0, 0},
    {7016, fftInteger,   0, 0},
    {7017, fftInteger,   0, 0}
};

ECOparam paramsSetTimeout[] =
{
    {7007, fftInteger, 0, 0}
};

ECOparam paramsSetProperty[] =
{
    {7008, fftCharacter, 0, 0},
    {7009, fftCharacter, 0, 0}
};

ECOparam paramsSetPartition[] =
{
    {7019, fftInteger, 0, 0}
};

ECOparam paramsSetSchemaRegistryUrl[] =
{
    {7021, fftCharacter, 0, 0}
};

ECOparam paramsSetSchemaRegistryUrlWithAuth[] =
{
    {7021, fftCharacter, 0,                  0},
    {7027, fftCharacter, EXTD_FLAG_PARAMOPT, 0},
    {7028, fftCharacter, EXTD_FLAG_PARAMOPT, 0}
};

ECOparam paramsSetSchema[] =
{
    {7022, fftCharacter, 0, 0}
};

ECOparam paramsGetTopics[] =
{
    {7024, fftList, EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsSetIncludeInternalTopics[] =
{
    {7025, fftBoolean, 0, 0}
};

ECOparam paramsSetSchemaRegistryCredentials[] =
{
    {7027, fftCharacter, 0, 0},
    {7028, fftCharacter, 0, 0}
};

ECOparam paramsGetSubjects[] =
{
    {7026, fftList, EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsGetSchemaBySubject[] =
{
    {7029, fftCharacter, 0,                    0},
    {7030, fftRow,       EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsGetSchemaById[] =
{
    {7031, fftInteger, 0,                    0},
    {7030, fftRow,     EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsRegisterSchema[] =
{
    {7029, fftCharacter, 0,                    0},
    {7032, fftCharacter, 0,                    0},
    {7030, fftRow,       EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsSetTransactionalId[] =
{
    {7033, fftCharacter, 0, 0}
};

ECOparam paramsSetKeySchema[] =
{
    {7034, fftCharacter, 0, 0}
};

ECOparam paramsSetKeyAvroEnabled[] =
{
    {7035, fftBoolean, 0, 0}
};

ECOmethodEvent oKafkaProducerFunctions[] =
{
    {cSetBrokerFunction,          6000, fftBoolean,   std::size(paramsSetBroker),          paramsSetBroker,       0, 0},
    {cSetTopicFunction,           6001, fftBoolean,   std::size(paramsSetTopic),           paramsSetTopic,        0, 0},
    {cProduceFunction,            6002, fftBoolean,   std::size(paramsProduce),            paramsProduce,         0, 0},
    {cProduceFromListFunction,    6003, fftBoolean,   std::size(paramsProduceFromList),    paramsProduceFromList, 0, 0},
    {cSetTimeoutFunction,         6007, fftBoolean,   std::size(paramsSetTimeout),         paramsSetTimeout,      0, 0},
    {cSetPropertyFunction,        6008, fftBoolean,   std::size(paramsSetProperty),        paramsSetProperty,     0, 0},
    {cSetTransactionalIdFunction, 6028, fftBoolean,   std::size(paramsSetTransactionalId), paramsSetTransactionalId,     0, 0},
    {cBeginTransactionFunction,   6029, fftBoolean,   0, 0, 0, 0},
    {cCommitTransactionFunction,  6030, fftBoolean,   0, 0, 0, 0},
    {cAbortTransactionFunction,   6031, fftBoolean,   0, 0, 0, 0},
    {cConnectFunction,            6011, fftBoolean,   0, 0, 0, 0},
    {cDisconnectFunction,         6012, fftNone,      0, 0, 0, 0},
    {cGetErrorMessageFunction,    6020, fftCharacter, 0, 0, 0, 0}
};

ECOmethodEvent oKafkaAvroProducerFunctions[] =
{
    {cSetBrokerFunction,                    6000, fftBoolean,   std::size(paramsSetBroker),                    paramsSetBroker,                    0, 0},
    {cSetTopicFunction,                     6001, fftBoolean,   std::size(paramsSetTopic),                     paramsSetTopic,                     0, 0},
    {cProduceFunction,                      6002, fftBoolean,   std::size(paramsProduce),                      paramsProduce,                      0, 0},
    {cProduceFromListFunction,              6003, fftBoolean,   std::size(paramsProduceFromList),              paramsProduceFromList,              0, 0},
    {cSetTimeoutFunction,                   6007, fftBoolean,   std::size(paramsSetTimeout),                   paramsSetTimeout,                   0, 0},
    {cSetSchemaRegistryUrlFunction,         6015, fftBoolean,   std::size(paramsSetSchemaRegistryUrlWithAuth), paramsSetSchemaRegistryUrlWithAuth, 0, 0},
    {cSetSchemaFunction,                    6016, fftBoolean,   std::size(paramsSetSchema),                    paramsSetSchema,                    0, 0},
    {cSetKeySchemaFunction,                 6032, fftBoolean,   std::size(paramsSetKeySchema),                 paramsSetKeySchema,                 0, 0},
    {cSetPropertyFunction,                  6008, fftBoolean,   std::size(paramsSetProperty),                  paramsSetProperty,                  0, 0},
    {cSetTransactionalIdFunction,           6028, fftBoolean,   std::size(paramsSetTransactionalId),           paramsSetTransactionalId,           0, 0},
    {cBeginTransactionFunction,             6029, fftBoolean,   0, 0, 0, 0},
    {cCommitTransactionFunction,            6030, fftBoolean,   0, 0, 0, 0},
    {cAbortTransactionFunction,             6031, fftBoolean,   0, 0, 0, 0},
    {cConnectFunction,                      6011, fftBoolean,   0, 0, 0, 0},
    {cDisconnectFunction,                   6012, fftNone,      0, 0, 0, 0},
    {cGetErrorMessageFunction,              6020, fftCharacter, 0, 0, 0, 0}
};

ECOmethodEvent oKafkaConsumerFunctions[] =
{
    {cSetBrokerFunction,       6000, fftBoolean,   std::size(paramsSetBroker),     paramsSetBroker,    0, 0},
    {cSetTopicFunction,        6001, fftBoolean,   std::size(paramsSetTopic),      paramsSetTopic,     0, 0},
    {cSetGroupIdFunction,      6004, fftBoolean,   std::size(paramsSetGroupId),    paramsSetGroupId,   0, 0},
    {cConsumeFunction,         6005, fftBoolean,   std::size(paramsConsume),       paramsConsume,      0, 0},
    {cCommitFunction,          6006, fftBoolean,   std::size(paramsCommit),        paramsCommit,       0, 0},
    {cSetTimeoutFunction,      6007, fftBoolean,   std::size(paramsSetTimeout),    paramsSetTimeout,   0, 0},
    {cSetPropertyFunction,     6008, fftBoolean,   std::size(paramsSetProperty),   paramsSetProperty,  0, 0},
    {cConnectFunction,         6011, fftBoolean,   0, 0, 0, 0},
    {cDisconnectFunction,      6012, fftNone,      0, 0, 0, 0},
    {cSetPartitionFunction,    6014, fftNone,      std::size(paramsSetPartition),  paramsSetPartition, 0, 0},
    {cSetClientIdFunction,     6017, fftBoolean,   std::size(paramsSetClientId),   paramsSetClientId,  0, 0},
    {cGetErrorMessageFunction, 6020, fftCharacter, 0, 0, 0, 0}
};

ECOmethodEvent oKafkaAvroConsumerFunctions[] =
{
    {cSetBrokerFunction,                    6000, fftBoolean,   std::size(paramsSetBroker),                    paramsSetBroker,                    0, 0},
    {cSetTopicFunction,                     6001, fftBoolean,   std::size(paramsSetTopic),                     paramsSetTopic,                     0, 0},
    {cSetGroupIdFunction,                   6004, fftBoolean,   std::size(paramsSetGroupId),                   paramsSetGroupId,                   0, 0},
    {cConsumeFunction,                      6005, fftBoolean,   std::size(paramsConsume),                      paramsConsume,                      0, 0},
    {cCommitFunction,                       6006, fftBoolean,   std::size(paramsCommit),                       paramsCommit,                       0, 0},
    {cSetTimeoutFunction,                   6007, fftBoolean,   std::size(paramsSetTimeout),                   paramsSetTimeout,                   0, 0},
    {cSetPropertyFunction,                  6008, fftBoolean,   std::size(paramsSetProperty),                  paramsSetProperty,                  0, 0},
    {cConnectFunction,                      6011, fftBoolean,   0, 0, 0, 0},                                   
    {cDisconnectFunction,                   6012, fftNone,      0, 0, 0, 0},                                   
    {cSetPartitionFunction,                 6014, fftNone,      std::size(paramsSetPartition),                 paramsSetPartition,                 0, 0},
    {cSetSchemaRegistryUrlFunction,         6015, fftBoolean,   std::size(paramsSetSchemaRegistryUrlWithAuth), paramsSetSchemaRegistryUrlWithAuth, 0, 0},
    {cSetClientIdFunction,                  6017, fftBoolean,   std::size(paramsSetClientId),                  paramsSetClientId,                  0, 0},
    {cSetKeyAvroEnabledFunction,            6033, fftBoolean,   std::size(paramsSetKeyAvroEnabled),            paramsSetKeyAvroEnabled,            0, 0},
    {cGetErrorMessageFunction,              6020, fftCharacter, 0, 0, 0, 0}
};

ECOmethodEvent oKafkaUtilsFunctions[] =
{
    {cSetBrokerFunction,                6000, fftBoolean,   std::size(paramsSetBroker),                paramsSetBroker,   0, 0},
    {cSetTimeoutFunction,               6007, fftBoolean,   std::size(paramsSetTimeout),               paramsSetTimeout,  0, 0},
    {cSetPropertyFunction,              6008, fftBoolean,   std::size(paramsSetProperty),              paramsSetProperty, 0, 0},
    {cConnectFunction,                  6011, fftBoolean,   0, 0, 0, 0},
    {cDisconnectFunction,               6012, fftNone,      0, 0, 0, 0},
    {cGetTopicsFunction,                6018, fftBoolean,   std::size(paramsGetTopics),                paramsGetTopics,   0, 0},
    {cGetErrorMessageFunction,          6020, fftCharacter, 0, 0, 0, 0},
    {cSetIncludeInternalTopicsFunction, 6019, fftBoolean,   std::size(paramsSetIncludeInternalTopics), paramsSetIncludeInternalTopics,   0, 0}
};

ECOmethodEvent oSchemaUtilsFunctions[] =
{
    {cSetSchemaRegistryUrlFunction,         6023, fftBoolean,   std::size(paramsSetSchemaRegistryUrl),         paramsSetSchemaRegistryUrl,         0, 0},
    {cSetTimeoutFunction,                   6007, fftBoolean,   std::size(paramsSetTimeout),                   paramsSetTimeout,                   0, 0},
    {cSetSchemaRegistryCredentialsFunction, 6024, fftBoolean,   std::size(paramsSetSchemaRegistryCredentials), paramsSetSchemaRegistryCredentials, 0, 0},
    {cGetSubjectsFunction,                  6021, fftBoolean,   std::size(paramsGetSubjects),                  paramsGetSubjects,                  0, 0},
    {cGetSchemaBySubjectFunction,           6025, fftBoolean,   std::size(paramsGetSchemaBySubject),           paramsGetSchemaBySubject,           0, 0},
    {cGetSchemaByIdFunction,                6026, fftBoolean,   std::size(paramsGetSchemaById),                paramsGetSchemaById,                0, 0},
    {cRegisterSchemaFunction,               6027, fftBoolean,   std::size(paramsRegisterSchema),               paramsRegisterSchema,               0, 0},
    {cGetErrorMessageFunction,              6020, fftCharacter, 0, 0, 0, 0}
};

constexpr qshort cFunctionsProducerCount = static_cast<qshort>(std::size(oKafkaProducerFunctions));
constexpr qshort cFunctionsAvroProducerCount = static_cast<qshort>(std::size(oKafkaAvroProducerFunctions));
constexpr qshort cFunctionsConsumerCount = static_cast<qshort>(std::size(oKafkaConsumerFunctions));
constexpr qshort cFunctionsAvroConsumerCount = static_cast<qshort>(std::size(oKafkaAvroConsumerFunctions));
constexpr qshort cFunctionsKafkaUtilsCount = static_cast<qshort>(std::size(oKafkaUtilsFunctions));
constexpr qshort cFunctionsSchemaUtilsCount = static_cast<qshort>(std::size(oSchemaUtilsFunctions));
constexpr qshort cObjectsCount = static_cast<qshort>(std::size(oKafkaObjects));

// Constructs an Omnis object
static qbool ecmObjectConstruct(EXTCompInfo *eci, LPARAM lParam)
{
   void *nvObj = ECOfindNVObject(eci->mOmnisInstance, lParam);
   if (nvObj == nullptr) {
      switch (eci->mCompId) {
      case cObject_KafkaProducer:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWKafkaProducer(reinterpret_cast<qobjinst>(lParam)));
         break;
      case cObject_KafkaConsumer:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWKafkaConsumer(reinterpret_cast<qobjinst>(lParam)));
         break;
      case cObject_KafkaAvroProducer:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWKafkaAvroProducer(reinterpret_cast<qobjinst>(lParam)));
         break;
      case cObject_KafkaAvroConsumer:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWKafkaAvroConsumer(reinterpret_cast<qobjinst>(lParam)));
         break;
      case cObject_KafkaUtils:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWKafkaUtils(reinterpret_cast<qobjinst>(lParam)));
         break;
      case cObject_SchemaUtils:
         ECOinsertNVObject(eci->mOmnisInstance, lParam, new MCWSchemaUtils(reinterpret_cast<qobjinst>(lParam)));
         break;
      default:
         return qfalse;
      }
   }
   return qtrue;
}

// Destroys an Omnis object
static qbool ecmObjectDestruct(EXTCompInfo *eci, WPARAM wParam, LPARAM lParam)
{
   if (wParam == ECM_WPARAM_OBJINFO) {
      void *obj = ECOremoveNVObject(eci->mOmnisInstance, lParam);
      if (obj) {
         switch (eci->mCompId) {
         case cObject_KafkaProducer: {
            MCWKafkaProducer *producer = reinterpret_cast<MCWKafkaProducer *>(obj);
            delete producer;
            producer = nullptr;
            break;
         }
         case cObject_KafkaConsumer: {
            MCWKafkaConsumer *consumer = reinterpret_cast<MCWKafkaConsumer *>(obj);
            delete consumer;
            consumer = nullptr;
            break;
         }
         case cObject_KafkaAvroProducer: {
            MCWKafkaAvroProducer *avroProducer = reinterpret_cast<MCWKafkaAvroProducer *>(obj);
            delete avroProducer;
            avroProducer = nullptr;
            break;
         }
         case cObject_KafkaAvroConsumer: {
            MCWKafkaAvroConsumer *avroConsumer = reinterpret_cast<MCWKafkaAvroConsumer *>(obj);
            delete avroConsumer;
            avroConsumer = nullptr;
            break;
         }
         case cObject_KafkaUtils: {
            MCWKafkaUtils *utils = reinterpret_cast<MCWKafkaUtils *>(obj);
            delete utils;
            utils = nullptr;
            break;
         }
         case cObject_SchemaUtils: {
            MCWSchemaUtils *utils = reinterpret_cast<MCWSchemaUtils *>(obj);
            delete utils;
            utils = nullptr;
            break;
         }
         default:
            return qfalse;
         }
      }
   }
   return qtrue;
}

// Auxiliary function used in the object copy process
template <typename T>
void ecmObjectCopy(EXTCompInfo *eci, void *srcObj, objCopyInfo *copyInfo)
{
   qobjinst pObjInst = reinterpret_cast<qobjinst>(copyInfo->mDestinationObject);

   T *destObjKafka = reinterpret_cast<T *>(ECOfindNVObject(eci->mOmnisInstance, copyInfo->mDestinationObject));
   T *srcObjKafka = reinterpret_cast<T *>(srcObj);
   if (destObjKafka == nullptr) {
      T *newDestObj = new T(pObjInst, srcObjKafka);
      ECOinsertNVObject(eci->mOmnisInstance, copyInfo->mDestinationObject, reinterpret_cast<void *>(newDestObj));
   }
   else {
      destObjKafka->setObject(pObjInst, srcObjKafka);
   }
}

// Copy an Omnis object
static qbool ecmObjectCopy(EXTCompInfo *eci, LPARAM lParam)
{
   objCopyInfo *copyInfo = reinterpret_cast<objCopyInfo *>(lParam);
   void *srcObj = ECOfindNVObject(eci->mOmnisInstance, copyInfo->mSourceObject);
   if (srcObj) {
      qobjinst pObjInst = reinterpret_cast<qobjinst>(copyInfo->mDestinationObject);

      switch (eci->mCompId) {
      case cObject_KafkaProducer:
         ecmObjectCopy<MCWKafkaProducer>(eci, srcObj, copyInfo);
         break;
      case cObject_KafkaConsumer:
         ecmObjectCopy<MCWKafkaConsumer>(eci, srcObj, copyInfo);
         break;
      case cObject_KafkaAvroProducer:
         ecmObjectCopy<MCWKafkaAvroProducer>(eci, srcObj, copyInfo);
         break;
      case cObject_KafkaAvroConsumer:
         ecmObjectCopy<MCWKafkaAvroConsumer>(eci, srcObj, copyInfo);
         break;
      case cObject_KafkaUtils:
         ecmObjectCopy<MCWKafkaUtils>(eci, srcObj, copyInfo);
         break;
      case cObject_SchemaUtils:
         ecmObjectCopy<MCWSchemaUtils>(eci, srcObj, copyInfo);
         break;
      }
   }
   return qtrue;
}

// Returns the list of functions of one Omnis class
static qbool ecmGetMethodName(EXTCompInfo *eci)
{
   if (eci->mCompId == cObject_KafkaProducer) {
      return ECOreturnMethods(gInstLib, eci, &oKafkaProducerFunctions[0], cFunctionsProducerCount);
   }
   else if (eci->mCompId == cObject_KafkaConsumer) {
      return ECOreturnMethods(gInstLib, eci, &oKafkaConsumerFunctions[0], cFunctionsConsumerCount);
   }
   else if (eci->mCompId == cObject_KafkaAvroProducer) {
      return ECOreturnMethods(gInstLib, eci, &oKafkaAvroProducerFunctions[0], cFunctionsAvroProducerCount);
   }
   else if (eci->mCompId == cObject_KafkaAvroConsumer) {
      return ECOreturnMethods(gInstLib, eci, &oKafkaAvroConsumerFunctions[0], cFunctionsAvroConsumerCount);
   }
   else if (eci->mCompId == cObject_KafkaUtils) {
      return ECOreturnMethods(gInstLib, eci, &oKafkaUtilsFunctions[0], cFunctionsKafkaUtilsCount);
   }
   else if (eci->mCompId == cObject_SchemaUtils) {
      return ECOreturnMethods(gInstLib, eci, &oSchemaUtilsFunctions[0], cFunctionsSchemaUtilsCount);
   }
   return qtrue;
}

// Calls a method of an Omnis class
static qbool ecmMethodCall(EXTCompInfo *eci, LPARAM lParam)
{
   void *object = ECOfindNVObject(eci->mOmnisInstance, lParam);
   if (object != nullptr) {
      if (eci->mCompId == cObject_KafkaProducer) {
         MCWKafkaProducer *producer = reinterpret_cast<MCWKafkaProducer *>(object);
         return producer->methodCall(eci);
      }
      else if (eci->mCompId == cObject_KafkaConsumer) {
         MCWKafkaConsumer *consumer = reinterpret_cast<MCWKafkaConsumer *>(object);
         return consumer->methodCall(eci);
      }
      else if (eci->mCompId == cObject_KafkaAvroProducer) {
         MCWKafkaAvroProducer *avroProducer = reinterpret_cast<MCWKafkaAvroProducer *>(object);
         return avroProducer->methodCall(eci);
      }
      else if (eci->mCompId == cObject_KafkaAvroConsumer) {
         MCWKafkaAvroConsumer *consumer = reinterpret_cast<MCWKafkaAvroConsumer *>(object);
         return consumer->methodCall(eci);
      }
      else if (eci->mCompId == cObject_KafkaUtils) {
         MCWKafkaUtils *consumer = reinterpret_cast<MCWKafkaUtils *>(object);
         return consumer->methodCall(eci);
      }
      else if (eci->mCompId == cObject_SchemaUtils) {
         MCWSchemaUtils *consumer = reinterpret_cast<MCWSchemaUtils *>(object);
         return consumer->methodCall(eci);
      }
   }

   return qfalse;
}

// Omnis disconnect
static qbool ecmDisconnect()
{
   return qtrue;
}

// DLL entry point function
extern "C" LRESULT OMNISWNDPROC MCWKafkaWndProc(HWND hwnd, UINT Msg, WPARAM wParam, LPARAM lParam, EXTCompInfo *eci)
{
   ECOsetupCallbacks(hwnd, eci);

   switch (Msg) {
   case ECM_CONNECT:
      return EXT_FLAG_LOADED | EXT_FLAG_ALWAYS_USABLE | EXT_FLAG_REMAINLOADED | EXT_FLAG_NVOBJECTS | EXT_FLAG_SESSION;

   case ECM_DISCONNECT:
      return ecmDisconnect();

   case ECM_GETOBJECT:
      return ECOreturnObjects(gInstLib, eci, &oKafkaObjects[0], cObjectsCount);

   case ECM_OBJCONSTRUCT:
      return ecmObjectConstruct(eci, lParam);

   case ECM_OBJDESTRUCT:
      return ecmObjectDestruct(eci, wParam, lParam);

   case ECM_OBJECT_COPY:
      return ecmObjectCopy(eci, lParam);

   case ECM_GETMETHODNAME:
      return ecmGetMethodName(eci);

   case ECM_METHODCALL:
      return ecmMethodCall(eci, lParam);

   case ECM_GETCOMPLIBINFO:
      return ECOreturnCompInfo(gInstLib, eci, cLibResName, 0);

   case ECM_ISUNICODE:
      return qtrue;

   case ECM_GETVERSION:
      return ECOreturnVersion(VERSION_MAJOR, VERSION_MINOR);
   }

   return WNDdefWindowProc(hwnd, Msg, wParam, lParam, eci);
}
