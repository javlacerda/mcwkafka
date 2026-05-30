/*
** MCWKafka - Omnis / Apache Kafka integration
** DLL Entry point
*/

#include "MCWKafka.h"
#include "MCWKafkaConsumer.h"
#include "MCWKafkaProducer.h"
#include "KafkaUtils.h"

const qshort VERSION_MAJOR = 1;
const qshort VERSION_MINOR = 6;

/*
** Global variables used in the communication with Omnis
*/
ECOobject oKafkaObjects[] =
{
    {cObject_KafkaProducer, 2000, 0, 1001},
    {cObject_KafkaConsumer, 2001, 0, 1001}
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
    {7013, fftInteger,   EXTD_FLAG_PARAMOPT, 0},
    {7003, fftCharacter, EXTD_FLAG_PARAMOPT, 0},
    {7011, fftList,      EXTD_FLAG_PARAMOPT, 0}
};

ECOparam paramsProduceFromList[] =
{
    {7004, fftList, EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsSetGroupId[] =
{
    {7005, fftCharacter, 0, 0}
};

ECOparam paramsConsume[] =
{
    {7006, fftList, EXTD_FLAG_PARAMALTER, 0}
};

ECOparam paramsSetTimeout[] =
{
    {7007, fftInteger, 0, 0}
};

ECOparam paramsSetConfig[] =
{
    {7008, fftCharacter, 0, 0},
    {7009, fftCharacter, 0, 0}
};

ECOparam paramsConnect[] =
{
    {7012, fftList, EXTD_FLAG_PARAMOPT, 0}
};

ECOmethodEvent oKafkaProducerFunctions[] =
{
    {cSetBrokerFunction,       6000, fftBoolean,   sizeof(paramsSetBroker) / sizeof(ECOparam),       paramsSetBroker,       0, 0},
    {cSetTopicFunction,        6001, fftBoolean,   sizeof(paramsSetTopic) / sizeof(ECOparam),        paramsSetTopic,        0, 0},
    {cProduceFunction,         6002, fftBoolean,   sizeof(paramsProduce) / sizeof(ECOparam),         paramsProduce,         0, 0},
    {cProduceFromListFunction, 6003, fftBoolean,   sizeof(paramsProduceFromList) / sizeof(ECOparam), paramsProduceFromList, 0, 0},
    {cSetTimeoutFunction,      6007, fftBoolean,   sizeof(paramsSetTimeout) / sizeof(ECOparam),      paramsSetTimeout,      0, 0},
    {cSetConfigFunction,       6008, fftBoolean,   sizeof(paramsSetConfig) / sizeof(ECOparam),       paramsSetConfig,       0, 0},
    {cConnectFunction,         6011, fftBoolean,   sizeof(paramsConnect) / sizeof(ECOparam),         paramsConnect,         0, 0},
    {cDisconnectFunction,      6012, fftNone,      0,                                                0,                     0, 0},
    {cGetErrorMessageFunction, 6020, fftCharacter, 0,                                                0,                     0, 0}
};

ECOmethodEvent oKafkaConsumerFunctions[] =
{
    {cSetBrokerFunction,       6000, fftBoolean,   sizeof(paramsSetBroker) / sizeof(ECOparam),  paramsSetBroker,  0, 0},
    {cSetTopicFunction,        6001, fftBoolean,   sizeof(paramsSetTopic) / sizeof(ECOparam),   paramsSetTopic,   0, 0},
    {cSetGroupIdFunction,      6004, fftBoolean,   sizeof(paramsSetGroupId) / sizeof(ECOparam), paramsSetGroupId, 0, 0},
    {cConsumeFunction,         6005, fftBoolean,   sizeof(paramsConsume) / sizeof(ECOparam),    paramsConsume,    0, 0},
    {cCommitFunction,          6006, fftBoolean,   0,                                           0,                0, 0},
    {cSetTimeoutFunction,      6007, fftBoolean,   sizeof(paramsSetTimeout) / sizeof(ECOparam), paramsSetTimeout, 0, 0},
    {cSetConfigFunction,       6008, fftBoolean,   sizeof(paramsSetConfig) / sizeof(ECOparam),  paramsSetConfig,  0, 0},
    {cConnectFunction,         6011, fftBoolean,   sizeof(paramsConnect) / sizeof(ECOparam),    paramsConnect,    0, 0},
    {cDisconnectFunction,      6012, fftNone,      0,                                           0,                0, 0},
    {cGetErrorMessageFunction, 6020, fftCharacter, 0,                                           0,                0, 0}
};

#define cFunctionsProducerCount (sizeof(oKafkaProducerFunctions) / sizeof(ECOmethodEvent))
#define cFunctionsConsumerCount (sizeof(oKafkaConsumerFunctions) / sizeof(ECOmethodEvent))
#define cObjectsCount (sizeof(oKafkaObjects) / sizeof(ECOobject))

/*
** Constructs an Omnis object
*/
qbool ecmObjectConstruct(EXTCompInfo *eci, LPARAM lParam)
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
         default:
            return qfalse;
      }
   }
   return qtrue;
}

/*
** Destroys an Omnis object
*/
qbool ecmObjectDestruct(EXTCompInfo *eci, WPARAM wParam, LPARAM lParam)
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
            default:
               return qfalse;
         }
      }
   }
   return qtrue;
}

/*
** Auxiliary function used in the object copy process
*/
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

/*
** Copy an Omnis object
*/
qbool ecmObjectCopy(EXTCompInfo *eci, LPARAM lParam)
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
      }
   }
   return qtrue;
}

/*
** Returns the list of functions of one Omnis class
*/
qbool ecmGetMethodName(EXTCompInfo *eci)
{
   if (eci->mCompId == cObject_KafkaProducer)
      return ECOreturnMethods(gInstLib, eci, &oKafkaProducerFunctions[0], cFunctionsProducerCount);
   else if (eci->mCompId == cObject_KafkaConsumer)
      return ECOreturnMethods(gInstLib, eci, &oKafkaConsumerFunctions[0], cFunctionsConsumerCount);
   return qtrue;
}

/*
** Calls a method of an Omnis class
*/
qbool ecmMethodCall(EXTCompInfo *eci, LPARAM lParam)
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
   }

   return qfalse;
}

/*
** Omnis disconnect
*/
qbool ecmDisconnect()
{
   kafkaWaitDestroyed();
   return qtrue;
}

/*
** DLL entry point function
*/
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
