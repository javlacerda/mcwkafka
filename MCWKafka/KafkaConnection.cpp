// Prozis.Tech, S. A. 2026
// MCWKafka - Kafka Connection Base
// KafkaConnection.cpp - Shared connection lifecycle implementation

#include "KafkaConnection.h"

// Constructor
KafkaConnection::KafkaConnection(const std::string &component)
   : m_component(component)
{
}

// Destructor
// Safety net: release any handle that a subclass forgot to clean up.
// Subclasses should call destroyHandle() from their own disconnect().
KafkaConnection::~KafkaConnection()
{
   destroyHandle();
}

// Public setters
void KafkaConnection::setBroker(const std::string &broker)
{
   m_broker = broker;
}

void KafkaConnection::setProperty(const std::string &property, const std::string &value)
{
   m_properties[property] = value;
}

void KafkaConnection::setTimeout(int timeoutSeconds)
{
   m_timeoutSec = timeoutSeconds;
}

// Public accessors
bool KafkaConnection::isConnected() const
{
   return m_connected;
}

std::string KafkaConnection::getErrorMessage() const
{
   return m_errorMessage;
}

// Private: error callback
// Invoked by librdkafka for non-fatal and fatal broker/client errors.
// opaque was set to 'this' by initConfig() via rd_kafka_conf_set_opaque().
void KafkaConnection::errorCallback(rd_kafka_t * /*rk*/, int err, const char *reason, void *opaque)
{
   if (opaque == nullptr) {
      return;
   }

   KafkaConnection *self = static_cast<KafkaConnection *>(opaque);

   if (self->m_errorMessage.empty()) {
      self->m_errorMessage = "Kafka error [" + std::to_string(err) + "]: " + std::string(reason ? reason : "");
   }
   else {
      self->m_errorMessage += "\nKafka error [" + std::to_string(err) + "]: " + std::string(reason ? reason : "");
   }
   //KafkaLogger::warn(self->m_component, self->m_errorMessage);
}

// Protected: virtual callback hook
// Default no-op.
// Subclasses override to register extra callbacks (e.g. dr_msg_cb).
void KafkaConnection::registerCallbacks(rd_kafka_conf_t * /*conf*/)
{
}

// Protected: configuration lifecycle
bool KafkaConnection::initConfig()
{
   if (m_conf != nullptr) {
      return true;
   }

   m_conf = rd_kafka_conf_new();
   if (!m_conf) {
      m_errorMessage = "Failed to allocate Kafka configuration object.";
      return false;
   }

   // Register the error callback; suppress librdkafka's own log callback.
   rd_kafka_conf_set_error_cb(m_conf, &KafkaConnection::errorCallback);
   rd_kafka_conf_set_log_cb(m_conf, nullptr);

   // Pass 'this' as opaque so errorCallback can reach m_errorMessage.
   // The pointer is stable because _impl objects are always heap-allocated
   // via std::unique_ptr inside the public Pimpl wrapper.
   rd_kafka_conf_set_opaque(m_conf, this);

   // Let subclasses register additional callbacks (e.g. delivery report).
   registerCallbacks(m_conf);

   return true;
}

// Applies the broker and any additional properties to the configuration object.
bool KafkaConnection::applyProperties()
{
   char errBuf[512];

   if (!m_broker.empty()) {
      if (rd_kafka_conf_set(m_conf, "bootstrap.servers", m_broker.c_str(), errBuf, sizeof(errBuf)) != RD_KAFKA_CONF_OK) {
         m_errorMessage = "Error setting 'bootstrap.servers': " + std::string(errBuf);
         return false;
      }
   }

   for (const auto &kv : m_properties) {
      if (rd_kafka_conf_set(m_conf, kv.first.c_str(), kv.second.c_str(), errBuf, sizeof(errBuf)) != RD_KAFKA_CONF_OK) {
         m_errorMessage = "Error setting property '" + kv.first + "': " + std::string(errBuf);
         return false;
      }
   }

   return true;
}

// Validates mandatory configuration settings are present and correct.
bool KafkaConnection::validateBroker() const
{
   if (!m_conf) {
      m_errorMessage = "Kafka configuration not initialised.";
      return false;
   }

   size_t sz = 0;

   if (rd_kafka_conf_get(m_conf, "bootstrap.servers", nullptr, &sz) != RD_KAFKA_CONF_OK || sz == 0) {
      m_errorMessage = "Property 'bootstrap.servers' is mandatory. Call setBroker() before connect().";
      return false;
   }

   return true;
}

//  Protected: handle lifecycle
bool KafkaConnection::createHandle(rd_kafka_type_t type)
{
   char errBuf[512];

   m_kafka = rd_kafka_new(type, m_conf, errBuf, sizeof(errBuf));
   if (!m_kafka) {
      m_errorMessage = "Failed to create Kafka handle: " + std::string(errBuf);
      // rd_kafka_new() destroys m_conf on failure
      m_conf = nullptr;
      return false;
   }

   // rd_kafka_new() takes ownership of m_conf on success
   m_conf = nullptr;
   return true;
}

// Protected: handle cleanup
void KafkaConnection::destroyHandle()
{
   if (m_kafka) {
      rd_kafka_destroy(m_kafka);
      m_kafka = nullptr;
   }

   if (m_conf) {
      rd_kafka_conf_destroy(m_conf);
      m_conf = nullptr;
   }
}
