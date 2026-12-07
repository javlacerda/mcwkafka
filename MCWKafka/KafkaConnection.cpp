// Prozis.Tech, S. A. 2026
// MCWKafka - Kafka Connection Base
// KafkaConnection.cpp - Shared connection lifecycle implementation

#include "KafkaConnection.h"

#ifdef _WIN32
#include <windows.h>
#endif

// Maximum number of client errors kept per operation —
// a broker outage can repeat the same error many times
static constexpr int cMaxClientErrors = 10;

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
void KafkaConnection::errorCallback(rd_kafka_t *rk, int err, const char *reason, void *opaque)
{
   if (opaque == nullptr) {
      return;
   }

   KafkaConnection *self = static_cast<KafkaConnection *>(opaque);

   if (err == RD_KAFKA_RESP_ERR__FATAL) {
      // Fetch the underlying error that caused the fatal state
      char fatalBuf[512];
      rd_kafka_resp_err_t fatalErr = rd_kafka_fatal_error(rk, fatalBuf, sizeof(fatalBuf));

      self->m_fatalError = true;
      self->m_fatalErrorMessage = "Fatal Kafka error [" + std::to_string(fatalErr) + "]: " + std::string(fatalBuf);
      return;
   }

   self->addClientError("Kafka error [" + std::to_string(err) + "]: ", reason ? reason : "");
}

// Private: log callback
// librdkafka reports the detailed cause of connection problems (SSL handshake,
// SASL authentication, wrong security.protocol...) only in its log; the error
// callback just gets a summary such as "1/1 brokers are down".
// With log.queue=true the logs are served by rd_kafka_poll() on the calling
// thread (see initConfig/createHandle), never from librdkafka's own threads.
void KafkaConnection::logCallback(const rd_kafka_t *rk, int level, const char *fac, const char *buf)
{
   constexpr int cLogWarning = 4;   // syslog levels: 0 = emergency ... 7 = debug

   KafkaConnection *self = static_cast<KafkaConnection *>(rd_kafka_opaque(rk));
   if (self == nullptr || level > cLogWarning) {
      return;
   }

   // Drop the "[thrd:...]: " prefix so the text matches the error callback's
   std::string message = buf ? buf : "";
   if (message.compare(0, 6, "[thrd:") == 0) {
      const size_t end = message.find("]: ");
      if (end != std::string::npos) {
         message.erase(0, end + 3);
      }
   }

   self->addClientError("Kafka log [" + std::string(fac ? fac : "") + "]: ", message);
}

// Converts text in the Windows ANSI code page (used by system error messages
// such as "Este anfitrião não é conhecido") to UTF-8. Valid UTF-8 is kept as is.
static std::string toUtf8(const std::string &text)
{
#ifdef _WIN32
   if (text.empty() ||
      MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.c_str(), static_cast<int>(text.size()), nullptr, 0) > 0) {
      return text;
   }

   const int wideLen = MultiByteToWideChar(CP_ACP, 0, text.c_str(), static_cast<int>(text.size()), nullptr, 0);
   std::wstring wide(static_cast<size_t>(wideLen), L'\0');
   MultiByteToWideChar(CP_ACP, 0, text.c_str(), static_cast<int>(text.size()), &wide[0], wideLen);

   const int utf8Len = WideCharToMultiByte(CP_UTF8, 0, wide.c_str(), wideLen, nullptr, 0, nullptr, nullptr);
   std::string utf8(static_cast<size_t>(utf8Len), '\0');
   WideCharToMultiByte(CP_UTF8, 0, wide.c_str(), wideLen, &utf8[0], utf8Len, nullptr, nullptr);
   return utf8;
#else
   return text;
#endif
}

// Private: stores a client error, keeping only the first few.
// The same message is often reported several times — by a broker outage, and
// by both the log and the error callback — so a message already stored (with
// any prefix) is skipped.
void KafkaConnection::addClientError(const std::string &prefix, const std::string &message)
{
   const std::string text = toUtf8(message);

   for (const auto &error : m_clientErrors) {
      if (error.size() >= text.size() && error.compare(error.size() - text.size(), std::string::npos, text) == 0) {
         return;
      }
   }

   ++m_clientErrorCount;
   if (m_clientErrorCount <= cMaxClientErrors) {
      m_clientErrors.push_back(prefix + text);
   }
}

// Protected: client error handling
void KafkaConnection::clearClientErrors()
{
   m_clientErrors.clear();
   m_clientErrorCount = 0;
}

void KafkaConnection::appendClientErrors()
{
   if (m_clientErrors.empty()) {
      return;
   }

   std::string errors;
   for (const auto &error : m_clientErrors) {
      if (!errors.empty()) {
         errors += "\n";
      }
      errors += error;
   }

   if (m_clientErrorCount > cMaxClientErrors) {
      errors += "\n(" + std::to_string(m_clientErrorCount - cMaxClientErrors) + " more client error(s) omitted)";
   }

   if (m_errorMessage.empty()) {
      m_errorMessage = errors;
   }
   else {
      m_errorMessage += "\n" + errors;
   }
}

bool KafkaConnection::checkFatalError()
{
   if (!m_fatalError) {
      return false;
   }

   m_errorMessage = m_fatalErrorMessage + "\nThe Kafka handle is no longer usable. Call disconnect() and connect() to recreate it.";
   return true;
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
   // A configuration left over from a failed connect() may hold stale
   // properties — always start from a fresh one.
   if (m_conf != nullptr) {
      rd_kafka_conf_destroy(m_conf);
      m_conf = nullptr;
   }

   m_conf = rd_kafka_conf_new();
   if (!m_conf) {
      m_errorMessage = "Failed to allocate Kafka configuration object.";
      return false;
   }

   // Register the error and log callbacks.
   // The log callback only runs on the calling thread because applyProperties()
   // sets log.queue=true (see there).
   rd_kafka_conf_set_error_cb(m_conf, &KafkaConnection::errorCallback);
   rd_kafka_conf_set_log_cb(m_conf, &KafkaConnection::logCallback);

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

   // Set after the user properties so it cannot be overridden: log.queue keeps
   // the log callback off librdkafka's internal threads — logs are queued and
   // served by rd_kafka_poll() on the calling thread (see createHandle()).
   if (rd_kafka_conf_set(m_conf, "log.queue", "true", errBuf, sizeof(errBuf)) != RD_KAFKA_CONF_OK) {
      m_errorMessage = "Error setting 'log.queue': " + std::string(errBuf);
      return false;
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
      // rd_kafka_new() only takes ownership of m_conf on success
      rd_kafka_conf_destroy(m_conf);
      m_conf = nullptr;
      return false;
   }

   // rd_kafka_new() takes ownership of m_conf on success
   m_conf = nullptr;

   // Forward the queued logs to the main queue, served by rd_kafka_poll()
   // (and by rd_kafka_consumer_poll() once the consumer redirects it).
   rd_kafka_set_log_queue(m_kafka, nullptr);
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

   // A fatal error belongs to the destroyed handle
   m_fatalError = false;
   m_fatalErrorMessage.clear();
   clearClientErrors();
}
