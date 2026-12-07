// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// SchemaRegistryClient.h - REST client for Confluent Schema Registry
//
// Responsibilities:
//   - Register a schema under a given subject
//   - Retrieve schema + schema ID by subject
//   - Cache results locally (std::map) to avoid repeated HTTP calls
//
// Dependencies (via vcpkg):
//   - libcurl          (vcpkg install curl:x64-windows)
//   - nlohmann-json    (vcpkg install nlohmann-json:x64-windows)

#ifndef _SCHEMA_REGISTRY_CLIENT_H_
#define _SCHEMA_REGISTRY_CLIENT_H_

#include <string>
#include <vector>
#include <map>
#include <cstdint>

// Data returned from / cached by the Schema Registry client.
//
// Populated by getSchema() / getOrRegisterSchema():
//   schemaId   — numeric schema ID used in the Confluent wire-format framing
//   schemaStr  — raw Avro JSON schema string
//   version    — version number of this schema under its subject (0 if unknown)
//   schemaType — schema format: "AVRO" (default), "JSON", or "PROTOBUF".
//                If the registry omits the field (older Confluent SR versions
//                do this for AVRO), defaults to "AVRO".
//
// version and schemaType are not populated by getSchemaById() because the
// /schemas/ids/{id} endpoint does not return them.
struct SchemaInfo
{
   int32_t     schemaId = -1;
   std::string schemaStr;           // raw Avro JSON schema string
   int32_t     version = 0;
   std::string schemaType;          // "AVRO" | "JSON" | "PROTOBUF" | ""
};

// SchemaRegistryClient
// Contacts a Confluent-compatible Schema Registry over HTTP.
// Results are kept in an in-process cache (std::map keyed by subject).
class SchemaRegistryClient
{
public:
   explicit SchemaRegistryClient(const std::string &baseUrl);
   ~SchemaRegistryClient() = default;

   // Not copyable
   SchemaRegistryClient(const SchemaRegistryClient &) = delete;
   SchemaRegistryClient &operator=(const SchemaRegistryClient &) = delete;

   // Sets HTTP Basic-Auth credentials (optional).
   void setCredentials(const std::string &user, const std::string &password);

   // Sets the HTTP timeout in seconds (default: 10).
   void setTimeout(int timeoutSeconds);

   // Retrieves the latest schema for the given subject.
   // On success, fills 'info' and caches the result.
   // Returns false on error — call getErrorMessage() for details.
   bool getSchema(const std::string &subject, SchemaInfo &info);

   // Registers 'schemaStr' under 'subject'.
   // If the schema already exists the registry returns the existing ID.
   // On success, fills 'info' and caches it by schema ID.
   // Returns false on error — call getErrorMessage() for details.
   bool registerSchema(const std::string &subject, const std::string &schemaStr, SchemaInfo &info);

   // Resolves the schema a producer must use for 'subject'.
   // This is the preferred entry point for producers.
   //   - 'schemaStr' not empty: that exact schema — its existing ID if it is
   //     already registered under the subject, otherwise it is registered.
   //   - 'schemaStr' empty: the latest version of the subject (must exist).
   // Results are cached.
   bool getOrRegisterSchema(const std::string &subject, const std::string &schemaStr, SchemaInfo &info);

   // Fetches a schema directly by numeric ID via GET /schemas/ids/{id}.
   // Results are cached by ID — repeated calls for the same ID are free.
   // This is the entry point for consumers (schema ID comes from the wire-format payload).
   // Returns false on error — call getErrorMessage() for details.
   bool getSchemaById(int32_t schemaId, SchemaInfo &info);

   // Returns all subject names registered in the Schema Registry via GET /subjects.
   // Populates 'subjects' with the full list on success.
   // Returns false on error — call getErrorMessage() for details.
   bool getSubjects(std::vector<std::string> &subjects);

   // Removes a subject from the local caches (forces a fresh HTTP call next time).
   void invalidateCache(const std::string &subject);

   // Removes a schema ID from the ID cache.
   void invalidateCacheById(int32_t schemaId);

   // Clears all caches (subject, local schema and ID).
   void clearCache();

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   bool httpGet(const std::string &url, std::string &responseBody, long &httpStatus);
   bool httpPost(const std::string &url, const std::string &requestBody, std::string &responseBody, long &httpStatus);

   // GET /subjects/{subject}/versions/latest (no caching).
   bool fetchLatest(const std::string &subject, SchemaInfo &info, long &httpStatus);

   // POST /subjects/{subject}: is 'schemaStr' already registered under 'subject'?
   bool lookupSchema(const std::string &subject, const std::string &schemaStr, SchemaInfo &info, bool &found);

   std::string m_baseUrl;
   std::string m_user;
   std::string m_password;
   int         m_timeoutSec = 10;

   // Cache: subject -> latest SchemaInfo
   std::map<std::string, SchemaInfo> m_cache;

   // Cache: "<subject>\n<local schema>" -> SchemaInfo (producers with a local schema)
   std::map<std::string, SchemaInfo> m_localSchemaCache;

   // Cache: schema ID -> SchemaInfo (used by consumers)
   std::map<int32_t, SchemaInfo>     m_idCache;

   std::string m_errorMessage;
};

#endif // _SCHEMA_REGISTRY_CLIENT_H_