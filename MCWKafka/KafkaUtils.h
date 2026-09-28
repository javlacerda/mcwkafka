// Prozis.Tech, S. A. 2026
// MCWKafka - Kafka Broker Utilities
// KafkaUtils.h - Utility class for querying broker metadata
//
// Connects to a Kafka broker and provides read-only inspection methods.
// No message production or consumption — metadata queries only.

#ifndef _KAFKA_UTILS_H_
#define _KAFKA_UTILS_H_

#include <string>
#include <vector>
#include <map>
#include <memory>

// Forward declaration of the implementation class (Pimpl pattern)
class KafkaUtils_impl;

// KafkaUtils
//
// Wraps librdkafka's metadata API to inspect broker state without
// producing or consuming messages.
class KafkaUtils
{
public:
   KafkaUtils();
   ~KafkaUtils();

   // Not copyable
   KafkaUtils(const KafkaUtils &) = delete;
   KafkaUtils &operator=(const KafkaUtils &) = delete;

   // Sets the Kafka broker address(es).
   // e.g. "localhost:9092" or "broker1:9092,broker2:9092"
   void setBroker(const std::string &broker);

   // Sets an individual librdkafka configuration property.
   // e.g. setProperty("security.protocol", "SASL_PLAINTEXT")
   void setProperty(const std::string &property, const std::string &value);

   // Sets the timeout in seconds for broker connections and metadata requests.
   // Default: 10 seconds.
   void setTimeout(int timeoutSeconds);

   // Controls whether internal Kafka topics (names starting with "__")
   // are included in the results of getTopics().
   // Default: false (internal topics are excluded).
   void setIncludeInternalTopics(bool include);

   // Connects to the broker.
   // Returns false on failure — call getErrorMessage() for details.
   bool connect();

   // Disconnects from the broker and releases all resources.
   void disconnect();

   // Returns true if currently connected to the broker.
   bool isConnected() const;

   // Fetches the list of all topic names from the broker via a metadata request.
   // Internal topics (e.g. "__consumer_offsets") are excluded by default —
   // call setIncludeInternalTopics(true) to include them.
   //
   // Returns false on error — call getErrorMessage() for details.
   bool getTopics(std::vector<std::string> &topics);

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   std::unique_ptr<KafkaUtils_impl> m_pImpl;
};

#endif // _KAFKA_UTILS_H_