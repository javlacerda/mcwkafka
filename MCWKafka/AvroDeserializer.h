// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer with Schema Registry
// AvroDeserializer.h - Avro binary deserializer with Confluent wire-format framing
//
// This is the inverse of AvroSerializer.
//
// Wire format (Confluent):
//   Byte 0      : magic byte = 0x00
//   Bytes 1-4   : schema ID (big-endian int32)
//   Bytes 5+    : Avro binary-encoded payload
//
// Dependencies (via vcpkg):
//   - avro-cpp   (vcpkg install avro-cpp:x64-windows)

#ifndef _AVRO_DESERIALIZER_H_
#define _AVRO_DESERIALIZER_H_

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <utility>
#include <cstdint>

namespace avro { class ValidSchema; }

// AvroDeserializer
//
// Strips the Confluent framing, then decodes the Avro binary payload into a
// JSON object string using the supplied schema.
//
// Type mapping from Avro to JSON:
//   null    -> null
//   boolean -> true / false
//   int     -> number
//   long    -> number
//   float   -> number
//   double  -> number
//   string  -> string
//   bytes   -> string (raw bytes)
//   fixed   -> string (raw bytes)
//   decimal -> string with the exact value, e.g. "99.90" (bytes or fixed)
//   date / time / timestamp logical types -> number (underlying int / long)
//   record  -> object  (recursive)
//   array   -> array   (recursive)
//   map     -> object  (recursive)
//   enum    -> string (symbol name)
//   union   -> active branch converted recursively
class AvroDeserializer
{
public:
   AvroDeserializer() = default;
   ~AvroDeserializer() = default;

   // Strips the Confluent framing from 'payload' and decodes the Avro binary
   // using 'schemaStr'. Nested records, arrays, maps, and unions are handled
   // recursively.
   //
   // If the schema's root type is RECORD (the usual case for message values),
   // 'outJson' receives a JSON object string. For any other root type (e.g. a
   // bare "string"/"int"/... schema, typically used for message keys),
   // 'outJson' receives the decoded value directly — unquoted for strings,
   // enums and bytes, plain text for numbers/booleans/null.
   //
   // 'outSchemaId' receives the schema ID parsed from the framing header.
   //
   // Returns false on error — call getErrorMessage() for details.
   bool deserialize(const std::vector<uint8_t> &payload, const std::string &schemaStr, int32_t &outSchemaId, std::string &outJson);

   // Parses only the 5-byte Confluent framing header without decoding the payload.
   // Sets 'outSchemaId' and 'outAvroOffset' (byte index where Avro data starts).
   // Returns false if the payload is too short or the magic byte is invalid.
   static bool parseFraming(const std::vector<uint8_t> &payload, int32_t &outSchemaId, size_t &outAvroOffset);

   std::string getErrorMessage() const;

private:
   // Returns the compiled schema for 'schemaId', compiling it on first use.
   const avro::ValidSchema &compileSchema(int32_t schemaId, const std::string &schemaStr);

   std::string m_errorMessage;

   // Compiled schema cache: schema ID -> (schema text, compiled schema)
   std::map<int32_t, std::pair<std::string, std::shared_ptr<avro::ValidSchema>>> m_schemaCache;
};

#endif // _AVRO_DESERIALIZER_H_