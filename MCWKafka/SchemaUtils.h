// Prozis.Tech, S. A. 2026
// MCWKafka - Schema Registry Utilities
// SchemaUtils.h - High-level utility class for Schema Registry operations
//
// Provides a simple, stateless facade over SchemaRegistryClient for
// querying and inspecting schemas without requiring a Kafka connection.
//
// Typical usage:
//
//   SchemaUtils utils("http://localhost:8081");
//   utils.setCredentials("user", "password");  // optional
//
//   // List all subjects
//   std::vector<std::string> subjects;
//   utils.getSubjects(subjects);
//
//   // Fetch schema by subject name
//   SchemaInfo info;
//   utils.getSchemaBySubject("orders-value", info);
//   std::cout << info.schemaId << ": " << info.schemaStr << "\n";
//
//   // Fetch schema by numeric ID
//   utils.getSchemaById(42, info);
//
// Dependencies (via vcpkg):
//   - curl               (vcpkg install curl:x64-windows)
//   - nlohmann-json      (vcpkg install nlohmann-json:x64-windows)

#ifndef _SCHEMA_UTILS_H_
#define _SCHEMA_UTILS_H_

#include "SchemaRegistryClient.h"

#include <string>
#include <vector>
#include <memory>
#include <cstdint>

// SchemaUtils
//
// Stateless utility facade over SchemaRegistryClient.
// Does not hold a Kafka connection — Schema Registry only.
class SchemaUtils
{
public:
   // Creates a SchemaUtils bound to the given Schema Registry base URL.
   // e.g. "http://localhost:8081"
   SchemaUtils();
   ~SchemaUtils() = default;

   // Not copyable
   SchemaUtils(const SchemaUtils &)            = delete;
   SchemaUtils &operator=(const SchemaUtils &) = delete;

   // The configuration setters can be called in any order; the values are
   // applied to the Schema Registry client on the next operation.

   // Sets the base URL of the Schema Registry. e.g. "http://localhost:8081"
   // Mandatory before any operation.
   void setUrl(const std::string &url);

   // Sets HTTP Basic-Auth credentials for the Schema Registry (optional).
   void setCredentials(const std::string &user, const std::string &password);

   // Sets the HTTP request timeout in seconds (default: 10).
   void setTimeout(int timeoutSeconds);

   // Retrieves the latest schema for the given subject name.
   // Fills 'info' with the schema ID and schema JSON on success.
   //
   // e.g. subject = "orders-value"
   //
   // Returns false on error — call getErrorMessage() for details.
   bool getSchemaBySubject(const std::string &subject, SchemaInfo &info);

   // Retrieves a schema by its numeric ID.
   // Fills 'info' with the schema ID and schema JSON on success.
   //
   // Returns false on error — call getErrorMessage() for details.
   bool getSchemaById(int32_t schemaId, SchemaInfo &info);

   // Registers 'schemaStr' under the given subject name.
   // If an identical schema is already registered the registry returns the
   // existing ID (idempotent). Fills 'info' with the schema ID and schema
   // JSON on success.
   //
   // e.g. subject = "orders-value"
   //
   // Returns false on error — call getErrorMessage() for details.
   bool registerSchema(const std::string &subject, const std::string &schemaStr, SchemaInfo &info);

   // Returns a list of all subject names registered in the Schema Registry.
   // Populates 'subjects' on success.
   //
   // Returns false on error — call getErrorMessage() for details.
   bool getSubjects(std::vector<std::string> &subjects);

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   // Creates (or recreates, after a configuration change) the client.
   // Returns false if the URL was not set.
   bool ensureRegistry();

   std::unique_ptr<SchemaRegistryClient> m_registry;
   std::string m_url;
   std::string m_user;
   std::string m_password;
   int         m_timeoutSecs = 10;
   bool        m_configChanged = false;
   std::string m_errorMessage;
};

#endif