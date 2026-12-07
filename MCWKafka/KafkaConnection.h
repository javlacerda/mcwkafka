// Prozis.Tech, S. A. 2026
// MCWKafka - Kafka Connection Base
// KafkaConnection.h - Shared connection lifecycle for all Kafka _impl classes
//
// Encapsulates the duplicated rd_kafka_conf_t / rd_kafka_t lifecycle that was
// previously copy-pasted across KafkaProducer_impl, KafkaConsumer_impl, and
// KafkaUtils_impl.
//
// Subclasses call the protected helpers in their own connect() / disconnect():
//
//   initConfig()      — allocate rd_kafka_conf_t, register error callback,
//                       call registerCallbacks() for any extra callbacks
//   applyProperties() — write bootstrap.servers + m_properties into m_conf
//   validateBroker()  — assert that bootstrap.servers was supplied
//   createHandle()    — call rd_kafka_new(), transfer conf ownership
//   destroyHandle()   — destroy m_kafka + m_conf (null-safe)
//
// The error callback is registered automatically and collects client errors
// separately from m_errorMessage (see clearClientErrors / appendClientErrors).

#ifndef _KAFKA_CONNECTION_H_
#define _KAFKA_CONNECTION_H_

#include <string>
#include <map>
#include <vector>

#include <librdkafka/rdkafka.h>

// Forward declaration of the logger (included in the .cpp only)
//class KafkaLogger;

class KafkaConnection
{
public:
   explicit KafkaConnection(const std::string &component);
   virtual ~KafkaConnection();

   // Not copyable or movable
   KafkaConnection(const KafkaConnection &) = delete;
   KafkaConnection &operator=(const KafkaConnection &) = delete;

   // Sets the Kafka broker address(es). e.g. "localhost:9092" or "b1:9092,b2:9092"
   void setBroker(const std::string &broker);

   // Sets an individual librdkafka configuration property.
   void setProperty(const std::string &property, const std::string &value);

   // Sets the timeout in seconds for connections and flush operations. Default: 10 seconds.
   void setTimeout(int timeoutSeconds);

   // Returns true if the handle has been successfully created.
   bool isConnected() const;

   // Returns the last error message.
   std::string getErrorMessage() const;

protected:
   // Allocates rd_kafka_conf_t, registers the error and log callbacks
   // (opaque = this), then calls registerCallbacks().
   // Safe to call multiple times — any existing conf (e.g. left over from a
   // failed connect()) is discarded and a fresh one is created.
   // Returns false and sets m_errorMessage on failure.
   bool initConfig();

   // Writes bootstrap.servers and all entries in m_properties into m_conf,
   // then forces log.queue=true (required by the log callback).
   // Must be called after initConfig() and before createHandle().
   // Returns false and sets m_errorMessage on failure.
   bool applyProperties();

   // Verifies that bootstrap.servers has been configured.
   // Returns false and sets m_errorMessage if it was not.
   bool validateBroker() const;

   // Calls rd_kafka_new() to create the Kafka handle of the requested type.
   // Transfers ownership of m_conf to librdkafka (sets m_conf = nullptr).
   // Returns false and sets m_errorMessage on failure.
   bool createHandle(rd_kafka_type_t type);

   // Destroys m_kafka and m_conf. Null-safe — safe to call multiple times.
   // Does NOT call rd_kafka_flush() or rd_kafka_consumer_close() —
   // subclasses are responsible for those before calling destroyHandle().
   void destroyHandle();

   // Override in subclasses to register additional callbacks on m_conf.
   // Called at the end of initConfig(), before any properties are applied.
   // Default implementation is a no-op.
   virtual void registerCallbacks(rd_kafka_conf_t *conf);

   // Client errors reported by librdkafka through the error and log callbacks.
   // Most are transient (broker down, disconnects) and librdkafka recovers from
   // them on its own, so they never decide the result of an operation by
   // themselves; they are only appended to m_errorMessage as context when the
   // operation fails.

   // Discards the client errors collected so far. Call at the start of each operation.
   void clearClientErrors();

   // Appends the collected client errors (if any) to m_errorMessage.
   void appendClientErrors();

   // Returns true if librdkafka raised a fatal error, setting m_errorMessage.
   // After a fatal error the handle is unusable and must be recreated
   // (disconnect() + connect()).
   bool checkFatalError();

   // Shared state (accessible to subclasses)

   rd_kafka_conf_t *m_conf = nullptr;
   rd_kafka_t *m_kafka = nullptr;

   std::string                        m_broker;
   int                                m_timeoutSec = 10;
   bool                               m_connected = false;
   mutable std::string                m_errorMessage;
   std::map<std::string, std::string> m_properties;

private:
   // librdkafka error callback — registered for all handles.
   // opaque points to the owning KafkaConnection instance.
   static void errorCallback(rd_kafka_t *rk, int err, const char *reason, void *opaque);

   // librdkafka log callback — collects warnings and errors as client errors.
   static void logCallback(const rd_kafka_t *rk, int level, const char *fac, const char *buf);

   // Stores "<prefix><message>", skipping messages already stored and keeping only the first few.
   void addClientError(const std::string &prefix, const std::string &message);

   std::string m_component;

   std::vector<std::string> m_clientErrors;
   int         m_clientErrorCount = 0;
   bool        m_fatalError = false;
   std::string m_fatalErrorMessage;
};

#endif