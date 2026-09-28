// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Consumer with Schema Registry
// AvroDeserializer.cpp - Avro binary deserializer with Confluent wire-format framing

#include "AvroDeserializer.h"

#include <avro/Compiler.hh>
#include <avro/Decoder.hh>
#include <avro/Generic.hh>
#include <avro/GenericDatum.hh>
#include <avro/Schema.hh>
#include <avro/Stream.hh>
#include <avro/ValidSchema.hh>

#include <nlohmann/json.hpp>

#include <sstream>
#include <stdexcept>

// Internal helpers
namespace {

   // Recursively converts an Avro GenericDatum to a nlohmann::json value, guided by its schema node.
   //
   // Supported types: null, bool, int, long, float, double, string, bytes,
   //                  enum, record (nested), array, map, union.
   nlohmann::json datumToJson(const avro::GenericDatum &datum, const avro::NodePtr &node)
   {
      using namespace avro;

      const Type type = datum.type();

      if (type == AVRO_UNION) {
         const GenericUnion &u = datum.value<GenericUnion>();
         const GenericDatum &inner = u.datum();
         const Type innerType = inner.type();

         // Find the first branch whose Avro type matches the active datum type.
         // This is correct for all practical schemas — union branches are
         // typically distinct types (e.g. ["null","string"], ["null","MyRecord"]).
         for (size_t i = 0; i < node->leaves(); ++i) {
            if (node->leafAt(i)->type() == innerType)
               return datumToJson(inner, node->leafAt(i));
         }

         // Fallback: first branch (leaf types such as null/string need no node)
         return datumToJson(inner, node->leafAt(0));
      }

      switch (type)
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
         return std::string(b.begin(), b.end());
      }
      case AVRO_ENUM: {
         return datum.value<GenericEnum>().symbol();
      }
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
         const NodePtr &valueNode = node->leafAt(0);
         nlohmann::json obj = nlohmann::json::object();
         for (const auto &kv : map.value()) {
            obj[kv.first] = datumToJson(kv.second, valueNode);
         }
         return obj;
      }
      default:
         return nullptr;
      }
   }

} // anonymous namespace

// AvroDeserializer
std::string AvroDeserializer::getErrorMessage() const
{
   return m_errorMessage;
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
      // Parse and validate the Avro schema
      avro::ValidSchema validSchema;
      {
         std::istringstream iss(schemaStr);
         avro::compileJsonSchema(iss, validSchema);
      }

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
