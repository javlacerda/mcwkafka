// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// AvroSerializer.h - Avro binary serializer with Confluent wire format framing
//
// Wire format (Confluent):
//   Byte 0      : magic byte = 0x00
//   Bytes 1-4   : schema ID (big-endian int32)
//   Bytes 5+    : Avro binary-encoded payload
//
// Dependencies (via vcpkg):
//   - avro-cpp   (vcpkg install avro-cpp:x64-windows)

#ifndef _AVRO_SERIALIZER_H_
#define _AVRO_SERIALIZER_H_

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <utility>
#include <cstdint>

namespace avro { class ValidSchema; }

// AvroSerializer
//
// Takes a schema string (JSON) and a JSON object string payload,
// serialises the data using Apache Avro binary encoding, then prepends the
// Confluent magic byte + schema ID to produce the final wire payload.
class AvroSerializer
{
public:
   AvroSerializer() = default;
   ~AvroSerializer() = default;

   // Serialises a JSON object string according to 'schemaStr', prepends the
   // Confluent framing (magic byte 0x00 + big-endian schemaId), and writes
   // the result to 'outPayload'.
   //
   // Unlike serialize(), this overload accepts a full JSON string and handles
   // nested objects, arrays, maps, enums, and union types recursively.
   //
   // If 'schemaStr' has a RECORD root, 'jsonPayload' must be a JSON object
   // whose keys match the Avro record field names. Values may be any JSON
   // type (string, number, boolean, object, array, null) — each is converted
   // to the correct Avro type based on the schema definition.
   //
   // If 'schemaStr' has any other root type (e.g. a bare "string"/"int"/...
   // schema — typically used for message keys), 'jsonPayload' may be either
   // valid JSON or a raw unquoted value; if it fails to parse as JSON it is
   // used verbatim as the literal scalar value (so a "string"-schema key of
   // "order-42" does not need to be pre-quoted as "\"order-42\"").
   //
   // Union fields are resolved either from Avro JSON encoding
   // ({"TypeName": value}) or automatically: branches whose type matches the
   // JSON value type are tried first, then the remaining ones, and the first
   // branch the value converts to is used.
   //
   // Record fields missing from the JSON take the schema "default"; without a
   // default, a nullable (union with "null") field is set to null and any
   // other field is an error.
   //
   // Logical types:
   //   decimal (bytes/fixed)  — JSON number or string, e.g. 99.9 or "99.90".
   //                            More decimal places than the scale is an error.
   //   date                   — days since epoch, or "YYYY-MM-DD".
   //   time-millis/micros     — time of day as a number, or "HH:MM[:SS[.fff]]".
   //   timestamp-* / local-timestamp-*
   //                          — number, or "YYYY-MM-DD[THH:MM[:SS[.fff]]][Z|+HH:MM]".
   //                            A timestamp without offset is taken as UTC.
   //
   // Conversion errors report the path of the offending field,
   // e.g. "items[2].qty: expected int, got string \"abc\"".
   //
   // Returns false on error — call getErrorMessage() for details.
   bool serializeJson(const std::string &schemaStr, int32_t schemaId, const std::string &jsonPayload, std::vector<uint8_t> &outPayload);

   // Returns the last error message.
   std::string getErrorMessage() const;

private:
   // Prepends Confluent framing bytes to an Avro binary blob.
   //   [0x00][schemaId BE 4 bytes][avroBinary...]
   static void prependFraming(int32_t schemaId, const std::vector<uint8_t> &avroBinary, std::vector<uint8_t> &outPayload);

   // Returns the compiled schema for 'schemaId', compiling it on first use.
   const avro::ValidSchema &compileSchema(int32_t schemaId, const std::string &schemaStr);

   std::string m_errorMessage;

   // Compiled schema cache: schema ID -> (schema text, compiled schema)
   std::map<int32_t, std::pair<std::string, std::shared_ptr<avro::ValidSchema>>> m_schemaCache;
};

#endif // _AVRO_SERIALIZER_H_