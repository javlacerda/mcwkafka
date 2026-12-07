// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer
// KafkaProducer.h - Public interface for the Kafka Producer class

#ifndef _KAFKA_PRODUCER_H_
#define _KAFKA_PRODUCER_H_

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <cstdint>

// Structure representing a message header (key/value pair)
struct KafkaMessageHeader
{
   std::string name;
   std::string value;
};

// Structure representing a message to be produced.
// After produce() returns, partition and offset are filled in.
struct KafkaMessage
{
   std::string                      key;
   std::string                      payload;
   int32_t                          partition  = -1;   // -1 = auto-assign
   std::vector<KafkaMessageHeader>  headers;

   // Filled by produce() after delivery confirmation
   int32_t                          resultPartition = -1;
   int64_t                          resultOffset    = -1;
   int64_t                          timestamp = -1;  // ms since Unix epoch assigned by the broker
   bool                             delivered       = false;
   int                              errorCode       = 0;
};

// Forward declaration of the implementation class (Pimpl Pattern)
class KafkaProducer_impl;

// KafkaProducer
// Main class. Wraps KafkaProducer_impl via the Pimpl pattern.
class KafkaProducer
{
public:
   KafkaProducer();
   ~KafkaProducer();

   // Deleted copy/move — connection is not copyable
   KafkaProducer(const KafkaProducer &)            = delete;
   KafkaProducer &operator=(const KafkaProducer &) = delete;

   // Sets the Kafka broker address(es). e.g. "localhost:9092" or "broker1:9092,broker2:9092"
   void setBroker(const std::string &broker);

   // Sets the topic to produce messages to.
   // Can also be called while connected: the following produce() calls use the new topic.
   // Returns false on failure — call getErrorMessage() for details.
   bool setTopic(const std::string &topic);

   // Sets an individual Kafka configuration property.
   // Refer to librdkafka documentation for valid property names.
   // e.g. setProperty("message.timeout.ms", "5000")
   void setProperty(const std::string &property, const std::string &value);

   // Sets the timeout (in seconds) used for flush/poll operations.
   void setTimeout(int timeoutSeconds);

   void setTransactionalId(const std::string &transactionalId);

   // Establishes the connection to the broker.
   // Returns false on failure — call getErrorMessage() for details.
   bool connect();

   // Disconnects from the broker and releases all resources.
   void disconnect();

   // Returns true if currently connected.
   bool isConnected() const;

   // Produces a batch of messages.
   // Each KafkaMessage in the vector will have resultPartition,
   // resultOffset and delivered filled in after the call.
   // Returns false if any message failed — call getErrorMessage() for details.
   bool produce(std::vector<KafkaMessage> &messages);

   bool beginTransaction();
   bool commitTransaction();
   bool abortTransaction();

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   std::unique_ptr<KafkaProducer_impl> m_pImpl;
};

#endif // _KAFKA_PRODUCER_H_