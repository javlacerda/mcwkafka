// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// AvroSerializer.cpp - Avro binary serializer with Confluent wire format framing

#include "AvroSerializer.h"

#include <avro/Compiler.hh>
#include <avro/Encoder.hh>
#include <avro/Generic.hh>
#include <avro/GenericDatum.hh>
#include <avro/Schema.hh>
#include <avro/Stream.hh>
#include <avro/ValidSchema.hh>
#include <avro/Writer.hh>

#include <nlohmann/json.hpp>

#include <sstream>
#include <stdexcept>

//  Internal helpers
namespace {

   // Returns a zero/default GenericDatum for a given schema node.
   // Used when the caller does not supply a value for a field.
   avro::GenericDatum defaultDatumForNode(const avro::NodePtr &node)
   {
      using namespace avro;
      switch (node->type()) {
      case AVRO_NULL:   return GenericDatum();
      case AVRO_BOOL:   return GenericDatum(false);
      case AVRO_INT:    return GenericDatum(int32_t(0));
      case AVRO_LONG:   return GenericDatum(int64_t(0));
      case AVRO_FLOAT:  return GenericDatum(0.0f);
      case AVRO_DOUBLE: return GenericDatum(0.0);
      case AVRO_STRING: return GenericDatum(std::string{});
      case AVRO_UNION:  return GenericDatum();  // null branch
      default:          return GenericDatum();
      }
   }

   // Recursively converts a nlohmann::json value to a GenericDatum,
   // guided by the Avro schema node.
   //
   // Supported types: null, boolean, int, long, float, double, string, bytes,
   //                  enum, record (nested), array, map, union.
   //
   // Union resolution priority:
   //   1. Avro JSON encoding {"TypeName": value} — exact branch name match.
   //   2. JSON null → null branch.
   //   3. JSON value type matched to Avro branch type.
   //   4. First non-null branch (fallback).
   avro::GenericDatum jsonToDatum(const avro::NodePtr &node, const nlohmann::json &j);

   //  findUnionBranch
   size_t findUnionBranch(const avro::NodePtr &node, const nlohmann::json &j)
   {
      using namespace avro;

      // 1. Avro JSON union encoding: {"BranchName": value}
      if (j.is_object() && j.size() == 1) {
         const std::string &key = j.begin().key();
         for (size_t i = 0; i < node->leaves(); ++i) {
            const NodePtr &branch = node->leafAt(i);
            if (branch->hasName() && branch->name().fullname() == key) {
               return i;
            }

            switch (branch->type()) {
            case AVRO_NULL:
               if (key == "null") 
                  return i; 
               break;
            case AVRO_BOOL:
               if (key == "boolean") 
                  return i; 
               break;
            case AVRO_INT: 
               if (key == "int") 
                  return i;
               break;
            case AVRO_LONG:
               if (key == "long")
                  return i;
               break;
            case AVRO_FLOAT:  
               if (key == "float")
                  return i;
               break;
            case AVRO_DOUBLE:
               if (key == "double")
                  return i;
               break;
            case AVRO_STRING:
               if (key == "string")
                  return i;
               break;
            case AVRO_BYTES:
               if (key == "bytes")
                  return i;
               break;
            default:
               break;
            }
         }
      }

      // 2. JSON null -> null branch
      if (j.is_null()) {
         for (size_t i = 0; i < node->leaves(); ++i) {
            if (node->leafAt(i)->type() == AVRO_NULL) {
               return i;
            }
         }
      }

      // 3. Match by JSON value type
      for (size_t i = 0; i < node->leaves(); ++i) {
         const NodePtr &branch = node->leafAt(i);

         switch (branch->type()) {
         case AVRO_BOOL:
            if (j.is_boolean())
               return i;
            break;
         case AVRO_STRING:
            if (j.is_string())
               return i;
            break;
         case AVRO_ARRAY:
            if (j.is_array())
               return i;
            break;
         case AVRO_RECORD:
            if (j.is_object())
               return i;
            break;
         case AVRO_MAP:
            if (j.is_object())
               return i;
            break;
         case AVRO_INT:
         case AVRO_LONG:
            if (j.is_number_integer())
               return i;
            break;
         case AVRO_FLOAT:
         case AVRO_DOUBLE:
            if (j.is_number_float())
               return i;
            break;
         default:
            break;
         }
      }

      // 4. Fallback: first non-null branch
      for (size_t i = 0; i < node->leaves(); ++i) {
         if (node->leafAt(i)->type() != AVRO_NULL) {
            return i;
         }
      }

      return 0;
   }

   // jsonToDatum
   avro::GenericDatum jsonToDatum(const avro::NodePtr &node, const nlohmann::json &j)
   {
      using namespace avro;

      switch (node->type()) {
      case AVRO_NULL:
         return GenericDatum();

      case AVRO_BOOL:
         if (j.is_boolean())
            return GenericDatum(j.get<bool>());

         if (j.is_string())
            return GenericDatum(j.get<std::string>() == "true" || j.get<std::string>() == "1");

         return GenericDatum(false);

      case AVRO_INT:
         if (j.is_number())
            return GenericDatum(j.get<int32_t>());

         if (j.is_string())
            return GenericDatum(static_cast<int32_t>(std::stoi(j.get<std::string>())));

         return GenericDatum(int32_t(0));

      case AVRO_LONG:
         if (j.is_number())
            return GenericDatum(j.get<int64_t>());

         if (j.is_string())
            return GenericDatum(static_cast<int64_t>(std::stoll(j.get<std::string>())));

         return GenericDatum(int64_t(0));

      case AVRO_FLOAT:
         if (j.is_number())
            return GenericDatum(j.get<float>());

         if (j.is_string())
            return GenericDatum(std::stof(j.get<std::string>()));

         return GenericDatum(0.0f);

      case AVRO_DOUBLE:
         if (j.is_number())
            return GenericDatum(j.get<double>());

         if (j.is_string())
            return GenericDatum(std::stod(j.get<std::string>()));

         return GenericDatum(0.0);

      case AVRO_STRING:
         if (j.is_string())
            return GenericDatum(j.get<std::string>());

         return GenericDatum(j.dump());  // non-string -> JSON text as string

      case AVRO_BYTES: {
         std::string raw = j.is_string() ? j.get<std::string>() : j.dump();
         GenericDatum d(node);
         std::vector<uint8_t> &bytes = d.value<std::vector<uint8_t>>();
         bytes.assign(raw.begin(), raw.end());
         return d;
      }

      case AVRO_ENUM: {
         GenericDatum d(node);
         GenericEnum &e = d.value<GenericEnum>();
         e.set(j.is_string() ? j.get<std::string>() : j.dump());
         return d;
      }

      case AVRO_RECORD: {
         GenericDatum  d(node);
         GenericRecord &rec = d.value<GenericRecord>();
         const nlohmann::json &obj = j.is_object() ? j : nlohmann::json::object();
         for (size_t i = 0; i < node->leaves(); ++i) {
            const std::string &name = node->nameAt(i);
            const NodePtr &leaf = node->leafAt(i);
            auto it = obj.find(name);
            rec.setFieldAt(i, (it != obj.end())
               ? jsonToDatum(leaf, *it)
               : defaultDatumForNode(leaf));
         }
         return d;
      }

      case AVRO_ARRAY: {
         GenericDatum  d(node);
         GenericArray &arr = d.value<GenericArray>();
         const NodePtr &itemNode = node->leafAt(0);  // element type
         if (j.is_array())
         {
            arr.value().reserve(j.size());
            for (const auto &elem : j)
               arr.value().push_back(jsonToDatum(itemNode, elem));
         }
         return d;
      }

      case AVRO_MAP: {
         GenericDatum  d(node);
         GenericMap &map = d.value<GenericMap>();
         const NodePtr &valueNode = node->leafAt(0);  // value type (keys always string)
         if (j.is_object())
         {
            map.value().reserve(j.size());
            for (const auto &kv : j.items())
               map.value().emplace_back(kv.key(), jsonToDatum(valueNode, kv.value()));
         }
         return d;
      }

      case AVRO_UNION: {
         const size_t   branchIdx = findUnionBranch(node, j);
         const NodePtr &branch = node->leafAt(branchIdx);

         // Unwrap Avro JSON encoding {"TypeName": value} if present
         const nlohmann::json &val =
            (j.is_object() && j.size() == 1) ? j.begin().value() : j;

         // avro-cpp infers the correct union branch from the returned datum type
         return jsonToDatum(branch, val);
      }

      default:
         throw std::runtime_error(
            "AvroSerializer: unsupported Avro type '" +
            std::to_string(static_cast<int>(node->type())) + "'.");
      }
   }

} // anonymous namespace

// AvroSerializer
std::string AvroSerializer::getErrorMessage() const
{
   return m_errorMessage;
}

// Prepends Confluent framing to an Avro binary blob:
//   [0x00][schemaId big-endian 4 bytes][avro binary...]
void AvroSerializer::prependFraming(int32_t schemaId, const std::vector<uint8_t> &avroBinary,std::vector<uint8_t> &outPayload)
{
   outPayload.clear();
   outPayload.reserve(5 + avroBinary.size());

   // Magic byte
   outPayload.push_back(0x00);

   // Schema ID — big-endian 4 bytes
   outPayload.push_back(static_cast<uint8_t>((schemaId >> 24) & 0xFF));
   outPayload.push_back(static_cast<uint8_t>((schemaId >> 16) & 0xFF));
   outPayload.push_back(static_cast<uint8_t>((schemaId >> 8) & 0xFF));
   outPayload.push_back(static_cast<uint8_t>(schemaId & 0xFF));

   // Avro binary payload
   outPayload.insert(outPayload.end(), avroBinary.begin(), avroBinary.end());
}

//
bool AvroSerializer::serializeJson(const std::string &schemaStr, int32_t schemaId, const std::string &jsonPayload, std::vector<uint8_t> &outPayload)
{
   m_errorMessage = "";

   try {
      // Parse and validate the Avro schema
      avro::ValidSchema validSchema;
      {
         std::istringstream iss(schemaStr);
         avro::compileJsonSchema(iss, validSchema);
      }

      const avro::NodePtr rootNode = validSchema.root();

      // Parse the payload.
      // A RECORD root always requires a proper JSON object (field-by-field
      // conversion below needs it). Any other root type (e.g. a bare
      // "string"/"int"/... schema, typically used for message keys) accepts
      // a raw, unquoted value too — e.g. key text "order-42" against a
      // "string" schema does not need to be pre-quoted as "\"order-42\"".
      nlohmann::json j;

      try {
         j = nlohmann::json::parse(jsonPayload);
      }
      catch (const nlohmann::json::parse_error &ex) {
         if (rootNode->type() == avro::AVRO_RECORD) {
            m_errorMessage = "JSON parse error: " + std::string(ex.what());
            return false;
         }
         // Non-record root: treat the raw text as a literal scalar value.
         j = nlohmann::json(jsonPayload);
      }

      if (rootNode->type() == avro::AVRO_RECORD && !j.is_object()) {
         m_errorMessage = "JSON payload must be a JSON object.";
         return false;
      }

      // Build GenericDatum recursively from JSON
      const avro::GenericDatum datum = jsonToDatum(rootNode, j);

      // Encode to Avro binary
      std::vector<uint8_t> avroBinary;
      {
         std::unique_ptr<avro::OutputStream> outStream = avro::memoryOutputStream();
         avro::EncoderPtr encoder = avro::binaryEncoder();
         encoder->init(*outStream);

         avro::GenericWriter writer(validSchema, encoder);
         writer.write(datum);
         encoder->flush();

         std::unique_ptr<avro::InputStream> inStream = avro::memoryInputStream(*outStream);
         const uint8_t *buf = nullptr;
         size_t bufLen = 0;

         while (inStream->next(&buf, &bufLen)) {
            avroBinary.insert(avroBinary.end(), buf, buf + bufLen);
         }
      }

      // Prepend Confluent framing
      prependFraming(schemaId, avroBinary, outPayload);
   }
   catch (const std::exception &ex) {
      m_errorMessage = "AvroSerializer error: " + std::string(ex.what());
      return false;
   }

   return true;
}
