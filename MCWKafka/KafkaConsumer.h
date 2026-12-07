// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer
// KafkaConsumer.h - Public interface for the Kafka Consumer class

#ifndef _KAFKA_CONSUMER_H_
#define _KAFKA_CONSUMER_H_

#include "KafkaProducer.h"   // reuses KafkaMessageHeader

#include <string>
#include <vector>
#include <cstdint>

// Identifies a specific partition offset to be committed.
//
// 'offset' is the offset of the last processed message. commitSync() adds 1
// before committing, following the Kafka convention that the committed offset
// is the next offset to fetch ("processed up to N, resume from N+1").
//
// Convenience: build from a received message with
//   { msg.topic, msg.partition, msg.offset }
struct KafkaCommitOffset
{
   std::string topic;
   int32_t     partition = -1;
   int64_t     offset    = -1;  // offset of the last processed message
};

// Structure representing a message received from Kafka.
struct KafkaConsumedMessage
{
   std::string                     topic;
   int32_t                         partition  = -1;
   int64_t                         offset     = -1;
   int64_t                         timestamp  = -1;   // ms since Unix epoch (-1 if unavailable)
   std::string                     key;
   std::string                     payload;
   std::vector<KafkaMessageHeader> headers;
};

// Forward declaration of the implementation class (Pimpl Pattern)
class KafkaConsumer_impl;

// KafkaConsumer
//
// High-level Kafka consumer wrapper over librdkafka.
// Supports consumer groups, auto-commit, and manual sync commit.
//
// Typical usage:
//
//   KafkaConsumer consumer;
//   consumer.setBroker("localhost:9092");
//   consumer.setTopic("orders");
//   consumer.setGroupId("my-group");
//
//   if (!consumer.connect()) { ... }
//
//   auto messages = consumer.consume(100, 1000);  // up to 100 msgs, 1 s timeout
//   for (auto &msg : messages) { ... }
//
//   consumer.disconnect();
class KafkaConsumer
{
public:
   KafkaConsumer();
   ~KafkaConsumer();

   // Not copyable
   KafkaConsumer(const KafkaConsumer &)            = delete;
   KafkaConsumer &operator=(const KafkaConsumer &) = delete;

   // Sets the Kafka broker address(es). e.g. "localhost:9092" or "broker1:9092,broker2:9092"
   void setBroker(const std::string &broker);

   // Sets the topic to consume from.
   void setTopic(const std::string &topic);

   // Sets the consumer group ID.
   // Required — must be non-empty before connect().
   void setGroupId(const std::string &groupId);

   // Sets a specific partition to consume from. 
   // Default: -1 (not set).
   //
   // -1:   subscribe mode: rd_kafka_subscribe() is used and the broker
   //       assigns partitions within the consumer group.
   //       group.id is mandatory in this mode.
   //
   // >= 0: assign mode: rd_kafka_assign() is used to consume directly
   //       from the given partition. group.id is not required.
   void setPartition(int32_t partition);

   // Sets the client ID reported to the broker.
   // Useful for identifying this consumer instance in broker logs and monitoring.
   // e.g. "my-service-consumer-1"
   void setClientId(const std::string &clientId);

   // Sets an individual librdkafka configuration property.
   // e.g. setProperty("auto.offset.reset", "earliest")
   void setProperty(const std::string &property, const std::string &value);

   // Sets how long connect() waits for the broker, in seconds. Default: 10.
   // consume() uses its own timeoutMs parameter.
   void setTimeout(int timeoutSeconds);

   // Subscribes to the topic and checks that the broker is reachable
   // within the timeout set by setTimeout().
   // Returns false on failure — call getErrorMessage() for details.
   bool connect();

   // Commits pending offsets and closes the consumer.
   void disconnect();

   // Returns true if currently connected and subscribed.
   bool isConnected() const;

   // Polls for up to maxMessages, waiting at most timeoutMs milliseconds in
   // total for the whole call. Received messages are appended to 'messages'.
   // Transient errors (end of partition, broker reconnects) do not fail the call.
   // Returns false on error — call getErrorMessage() for details.
   // On partial success (some messages received before an error),
   // 'messages' contains the messages read so far and false is returned.
   bool consume(int maxMessages, int timeoutMs, std::vector<KafkaConsumedMessage> &messages);

   // Commits the supplied offsets to the broker synchronously.
   // Only useful when auto-commit is disabled
   // (setProperty("enable.auto.commit", "false")).
   //
   // Each entry in 'offsets' specifies the topic/partition and the offset of
   // the last processed message (see KafkaCommitOffset).
   //
   // Returns false on error — call getErrorMessage() for details.
   bool commitSync(const std::vector<KafkaCommitOffset> &offsets);

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   std::unique_ptr<KafkaConsumer_impl> m_pImpl;
};

#endif 