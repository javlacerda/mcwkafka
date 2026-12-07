// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer with Schema Registry
// AvroDeserializer.cpp - Avro binary deserializer with Confluent wire-format framing

#include "AvroDeserializer.h"

#include <avro/Compiler.hh>
#include <avro/Decoder.hh>
#include <avro/Generic.hh>
#include <avro/GenericDatum.hh>
#include <avro/LogicalType.hh>
#include <avro/NodeImpl.hh>
#include <avro/Schema.hh>
#include <avro/Stream.hh>
#include <avro/ValidSchema.hh>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstdio>
#include <sstream>
#include <stdexcept>

// Internal helpers
namespace {

   // Named types referenced by name appear as symbolic nodes — resolve them.
   avro::NodePtr resolve(const avro::NodePtr &node)
   {
      return (node->type() == avro::AVRO_SYMBOLIC) ? avro::resolveSymbol(node) : node;
   }

   // Converts an Avro decimal (big-endian two's-complement unscaled value)
   // to its decimal text, e.g. {0x26, 0x0E} with scale 2 -> "97.42".
   std::string decodeDecimal(const std::vector<uint8_t> &bytes, int32_t scale)
   {
      if (bytes.empty()) {
         return "0";
      }

      const bool negative = (bytes[0] & 0x80) != 0;

      // Magnitude (unsigned, big-endian)
      std::vector<uint8_t> magnitude(bytes);
      if (negative) {
         for (auto &b : magnitude) {
            b = static_cast<uint8_t>(~b);
         }
         for (auto it = magnitude.rbegin(); it != magnitude.rend(); ++it) {
            if (++(*it) != 0) {
               break;
            }
         }
      }

      // Magnitude -> decimal digits (repeated division by 10)
      std::string digits;
      while (std::any_of(magnitude.begin(), magnitude.end(), [](uint8_t b) { return b != 0; })) {
         int remainder = 0;
         for (auto &b : magnitude) {
            const int current = remainder * 256 + b;
            b = static_cast<uint8_t>(current / 10);
            remainder = current % 10;
         }
         digits.push_back(static_cast<char>('0' + remainder));
      }

      if (digits.empty()) {
         digits = "0";
      }
      std::reverse(digits.begin(), digits.end());

      if (scale > 0) {
         if (digits.size() <= static_cast<size_t>(scale)) {
            digits.insert(0, static_cast<size_t>(scale) + 1 - digits.size(), '0');
         }
         digits.insert(digits.size() - static_cast<size_t>(scale), ".");
      }

      return (negative && digits.find_first_not_of("0.") != std::string::npos) ? "-" + digits : digits;
   }

   // Recursively converts an Avro GenericDatum to a nlohmann::json value, guided by its schema node.
   //
   // Supported types: null, bool, int, long, float, double, string, bytes,
   //                  fixed, enum, record (nested), array, map, union.
   // Decimals (bytes/fixed) are returned as strings to keep their exact value.
   nlohmann::json datumToJson(const avro::GenericDatum &datum, const avro::NodePtr &schemaNode)
   {
      using namespace avro;

      NodePtr node = resolve(schemaNode);

      // A union datum exposes the value of its active branch (type(), value<T>()),
      // so continue with the schema of that branch.
      if (node->type() == AVRO_UNION) {
         node = resolve(node->leafAt(datum.unionBranch()));
      }

      const bool isDecimal = (node->logicalType().type() == LogicalType::DECIMAL);

      switch (datum.type())
      {
      case AVRO_NULL:
         return nullptr;
      case AVRO_BOOL:
         return datum.value<bool>();
      case AVRO_INT:
         return datum.value<int32_t>();
      case AVRO_LONG:
         return datum.value<int64_t>();
      case AVRO_FLOAT:
         return datum.value<float>();
      case AVRO_DOUBLE:
         return datum.value<double>();
      case AVRO_STRING:
         return datum.value<std::string>();
      case AVRO_BYTES: {
         const auto &b = datum.value<std::vector<uint8_t>>();
         if (isDecimal) {
            return decodeDecimal(b, node->logicalType().scale());
         }
         return std::string(b.begin(), b.end());
      }
      case AVRO_FIXED: {
         const auto &b = datum.value<GenericFixed>().value();
         if (isDecimal) {
            return decodeDecimal(b, node->logicalType().scale());
         }
         return std::string(b.begin(), b.end());
      }
      case AVRO_ENUM:
         return datum.value<GenericEnum>().symbol();
      case AVRO_RECORD: {
         const GenericRecord &rec = datum.value<GenericRecord>();
         nlohmann::json obj = nlohmann::json::object();

         for (size_t i = 0; i < rec.fieldCount(); ++i) {
            obj[node->nameAt(i)] = datumToJson(rec.fieldAt(i), node->leafAt(i));
         }
         return obj;
      }
      case AVRO_ARRAY: {
         const GenericArray &arr = datum.value<GenericArray>();
         const NodePtr &itemNode = node->leafAt(0);
         nlohmann::json jArr = nlohmann::json::array();
         for (const auto &elem : arr.value()) {
            jArr.push_back(datumToJson(elem, itemNode));
         }
         return jArr;
      }
      case AVRO_MAP: {
         const GenericMap &map = datum.value<GenericMap>();
         const NodePtr &valueNode = node->leafAt(1);   // leaf 0 is the (string) key type
         nlohmann::json obj = nlohmann::json::object();
         for (const auto &kv : map.value()) {
            obj[kv.first] = datumToJson(kv.second, valueNode);
         }
         return obj;
      }
      default:
         throw std::runtime_error("unsupported Avro type " + toString(datum.type()));
      }
   }

} // anonymous namespace

// AvroDeserializer
std::string AvroDeserializer::getErrorMessage() const
{
   return m_errorMessage;
}

// Returns the compiled schema, compiling and caching it on first use.
// The cache is keyed by schema ID; the schema text is compared too, so a
// different schema under the same ID is recompiled instead of reused.
const avro::ValidSchema &AvroDeserializer::compileSchema(int32_t schemaId, const std::string &schemaStr)
{
   auto it = m_schemaCache.find(schemaId);
   if (it != m_schemaCache.end() && it->second.first == schemaStr) {
      return *it->second.second;
   }

   auto validSchema = std::make_shared<avro::ValidSchema>();
   std::istringstream iss(schemaStr);
   avro::compileJsonSchema(iss, *validSchema);

   m_schemaCache[schemaId] = std::make_pair(schemaStr, validSchema);
   return *validSchema;
}

// Validates and parses the 5-byte Confluent framing header:
//   [0x00][schemaId BE 4 bytes]
bool AvroDeserializer::parseFraming(const std::vector<uint8_t> &payload, int32_t &outSchemaId, size_t &outAvroOffset)
{
   if (payload.size() < 5)
      return false;

   if (payload[0] != 0x00)
      return false;

   outSchemaId = (static_cast<int32_t>(payload[1]) << 24) |
      (static_cast<int32_t>(payload[2]) << 16) |
      (static_cast<int32_t>(payload[3]) << 8) |
      static_cast<int32_t>(payload[4]);

   outAvroOffset = 5;
   return true;
}

//
bool AvroDeserializer::deserialize(const std::vector<uint8_t> &payload, const std::string &schemaStr, int32_t &outSchemaId, std::string &outJson)
{
   m_errorMessage = "";
   outJson.clear();

   // Parse Confluent framing
   size_t avroOffset = 0;
   if (!parseFraming(payload, outSchemaId, avroOffset)) {
      if (payload.size() < 5) {
         m_errorMessage = "AvroDeserializer: payload too short (" + std::to_string(payload.size()) + " bytes, need >= 5).";
      }
      else {
         char hexBuf[8];
         snprintf(hexBuf, sizeof(hexBuf), "0x%02X", payload[0]);
         m_errorMessage = std::string("AvroDeserializer: invalid magic byte (expected 0x00, got ") + hexBuf + ").";
      }
      return false;
   }

   try {
      const avro::ValidSchema &validSchema = compileSchema(outSchemaId, schemaStr);

      const avro::NodePtr &rootNode = validSchema.root();

      // Decode Avro binary
      std::unique_ptr<avro::InputStream> inStream = avro::memoryInputStream(payload.data() + avroOffset, payload.size() - avroOffset);

      avro::DecoderPtr decoder = avro::binaryDecoder();
      decoder->init(*inStream);

      avro::GenericDatum  datum(validSchema);
      avro::GenericReader reader(validSchema, decoder);
      reader.read(datum);

      // Convert GenericDatum -> JSON recursively.
      // A top-level string (or enum/bytes, both represented as JSON strings by
      // datumToJson) is written out raw/unquoted — the natural representation
      // for a primitive schema (e.g. a plain "string" key). Anything else
      // (record, array, map, number, boolean, null) is written as JSON text.
      const nlohmann::json result = datumToJson(datum, rootNode);
      outJson = result.is_string() ? result.get<std::string>() : result.dump();
   }
   catch (const std::exception &ex) {
      m_errorMessage = "AvroDeserializer error: " + std::string(ex.what());
      return false;
   }

   return true;
}
