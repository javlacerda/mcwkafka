// Prozis.Tech, S. A. 2026
// MCWKafka - Apache Kafka Producer with Schema Registry
// AvroSerializer.cpp - Avro binary serializer with Confluent wire format framing

#include "AvroSerializer.h"

#include <avro/Compiler.hh>
#include <avro/Encoder.hh>
#include <avro/Generic.hh>
#include <avro/GenericDatum.hh>
#include <avro/LogicalType.hh>
#include <avro/NodeImpl.hh>
#include <avro/Schema.hh>
#include <avro/Stream.hh>
#include <avro/ValidSchema.hh>

#include <nlohmann/json.hpp>

#include <cerrno>
#include <cfloat>
#include <cmath>
#include <cstdlib>
#include <sstream>
#include <stdexcept>

//  Internal helpers
namespace {

   using json = nlohmann::json;

   // Error raised while converting JSON to Avro.
   // The message already starts with the path of the offending field.
   class ConversionError : public std::runtime_error
   {
   public:
      using std::runtime_error::runtime_error;
   };

   [[noreturn]] void fail(const std::string &path, const std::string &message)
   {
      throw ConversionError((path.empty() ? std::string("<root>") : path) + ": " + message);
   }

   // Short description of a JSON value for error messages, e.g. "string \"abc\""
   std::string describe(const json &j)
   {
      std::string text = j.dump(-1, ' ', false, json::error_handler_t::replace);
      if (text.size() > 40) {
         text = text.substr(0, 37) + "...";
      }
      return std::string(j.type_name()) + " " + text;
   }

   std::string fieldPath(const std::string &path, const std::string &name)
   {
      return path.empty() ? name : path + "." + name;
   }

   std::string indexPath(const std::string &path, size_t index)
   {
      return path + "[" + std::to_string(index) + "]";
   }

   // Named types referenced by name appear as symbolic nodes — resolve them.
   avro::NodePtr resolve(const avro::NodePtr &node)
   {
      return (node->type() == avro::AVRO_SYMBOLIC) ? avro::resolveSymbol(node) : node;
   }

   avro::LogicalType::Type logicalTypeOf(const avro::NodePtr &node)
   {
      return node->logicalType().type();
   }

   // Numbers

   // Converts a JSON value to an integer within [minVal, maxVal].
   // Accepts integers, integral floating-point values (5.0) and numeric strings ("5").
   int64_t toInteger(const json &j, const std::string &path, int64_t minVal, int64_t maxVal, const char *typeName)
   {
      int64_t value = 0;

      if (j.is_number_unsigned()) {
         const uint64_t u = j.get<uint64_t>();
         if (u > static_cast<uint64_t>(maxVal)) {
            fail(path, "value " + j.dump() + " is out of range for " + typeName);
         }
         value = static_cast<int64_t>(u);
      }
      else if (j.is_number_integer()) {
         value = j.get<int64_t>();
      }
      else if (j.is_number_float()) {
         const double d = j.get<double>();
         if (std::trunc(d) != d) {
            fail(path, std::string("expected ") + typeName + ", got non-integer number " + j.dump());
         }
         if (!(d >= static_cast<double>(minVal) && d < -static_cast<double>(minVal))) {
            fail(path, "value " + j.dump() + " is out of range for " + typeName);
         }
         value = static_cast<int64_t>(d);
      }
      else if (j.is_string()) {
         const std::string &s = j.get_ref<const std::string &>();
         char *end = nullptr;
         errno = 0;
         const long long parsed = std::strtoll(s.c_str(), &end, 10);
         if (s.empty() || end != s.c_str() + s.size()) {
            fail(path, std::string("expected ") + typeName + ", got string \"" + s + "\"");
         }
         if (errno == ERANGE) {
            fail(path, "value " + s + " is out of range for " + typeName);
         }
         value = parsed;
      }
      else {
         fail(path, std::string("expected ") + typeName + ", got " + describe(j));
      }

      if (value < minVal || value > maxVal) {
         fail(path, "value " + std::to_string(value) + " is out of range for " + typeName);
      }

      return value;
   }

   // Converts a JSON number or numeric string to double.
   double toDouble(const json &j, const std::string &path, const char *typeName)
   {
      if (j.is_number()) {
         return j.get<double>();
      }

      if (j.is_string()) {
         const std::string &s = j.get_ref<const std::string &>();
         char *end = nullptr;
         errno = 0;
         const double parsed = std::strtod(s.c_str(), &end);
         if (s.empty() || end != s.c_str() + s.size()) {
            fail(path, std::string("expected ") + typeName + ", got string \"" + s + "\"");
         }
         if (errno == ERANGE) {
            fail(path, "value " + s + " is out of range for " + typeName);
         }
         return parsed;
      }

      fail(path, std::string("expected ") + typeName + ", got " + describe(j));
   }

   bool toBool(const json &j, const std::string &path)
   {
      if (j.is_boolean()) {
         return j.get<bool>();
      }

      if (j.is_string()) {
         const std::string &s = j.get_ref<const std::string &>();
         if (s == "true" || s == "1") {
            return true;
         }
         if (s == "false" || s == "0") {
            return false;
         }
      }

      if (j.is_number_integer() && (j.get<int64_t>() == 0 || j.get<int64_t>() == 1)) {
         return j.get<int64_t>() == 1;
      }

      fail(path, "expected boolean, got " + describe(j));
   }

   // True for strings such as "123" or "-5" (handled as numbers, not as ISO dates)
   bool isIntegerText(const std::string &s)
   {
      size_t pos = (!s.empty() && (s[0] == '-' || s[0] == '+')) ? 1 : 0;
      if (pos >= s.size()) {
         return false;
      }
      for (; pos < s.size(); ++pos) {
         if (s[pos] < '0' || s[pos] > '9') {
            return false;
         }
      }
      return true;
   }

   // Decimal logical type

   // Converts a decimal value (number or string such as "-99.90" or "1.5e3")
   // to its Avro representation: the unscaled value (value * 10^scale) as a
   // big-endian two's-complement integer.
   // fixedSize > 0 sign-extends the result to that size (decimal on 'fixed');
   // fixedSize == 0 returns the minimal number of bytes (decimal on 'bytes').
   std::vector<uint8_t> encodeDecimal(const json &j, int32_t precision, int32_t scale, size_t fixedSize, const std::string &path)
   {
      std::string text;
      if (j.is_string()) {
         text = j.get<std::string>();
      }
      else if (j.is_number()) {
         text = j.dump();   // shortest round-trip representation, e.g. 99.9
      }
      else {
         fail(path, "expected decimal, got " + describe(j));
      }

      // Parse [sign] digits [. digits] [e|E [sign] digits]
      size_t pos = 0;
      bool negative = false;
      if (pos < text.size() && (text[pos] == '-' || text[pos] == '+')) {
         negative = (text[pos] == '-');
         ++pos;
      }

      std::string intDigits;
      std::string fracDigits;
      bool seenDot = false;

      for (; pos < text.size() && text[pos] != 'e' && text[pos] != 'E'; ++pos) {
         const char c = text[pos];
         if (c >= '0' && c <= '9') {
            (seenDot ? fracDigits : intDigits) += c;
         }
         else if (c == '.' && !seenDot) {
            seenDot = true;
         }
         else {
            fail(path, "invalid decimal \"" + text + "\"");
         }
      }

      if (intDigits.empty() && fracDigits.empty()) {
         fail(path, "invalid decimal \"" + text + "\"");
      }

      long long exponent = 0;
      if (pos < text.size()) {
         const std::string expText = text.substr(pos + 1);
         if (!isIntegerText(expText) || expText.size() > 6) {
            fail(path, "invalid decimal \"" + text + "\"");
         }
         exponent = std::stoll(expText);
      }

      // Unscaled digits: value * 10^scale
      std::string digits = intDigits + fracDigits;
      const long long shift = exponent - static_cast<long long>(fracDigits.size()) + scale;

      if (shift > 1000) {
         fail(path, "decimal \"" + text + "\" is too large");
      }

      if (shift >= 0) {
         digits.append(static_cast<size_t>(shift), '0');
      }
      else {
         // Dropping digits is only allowed when they are zeros (no rounding)
         const size_t drop = static_cast<size_t>(-shift);
         const size_t keep = (drop >= digits.size()) ? 0 : digits.size() - drop;
         if (digits.find_first_not_of('0', keep) != std::string::npos) {
            fail(path, "decimal \"" + text + "\" has more decimal places than the schema scale (" + std::to_string(scale) + ")");
         }
         digits.erase(keep);
      }

      const size_t firstNonZero = digits.find_first_not_of('0');
      digits = (firstNonZero == std::string::npos) ? std::string() : digits.substr(firstNonZero);

      if (precision > 0 && digits.size() > static_cast<size_t>(precision)) {
         fail(path, "decimal \"" + text + "\" exceeds the schema precision (" + std::to_string(precision) + ")");
      }

      // Decimal digits -> big-endian magnitude
      std::vector<uint8_t> bytes;
      for (char c : digits) {
         int carry = c - '0';
         for (auto it = bytes.rbegin(); it != bytes.rend(); ++it) {
            const int v = (*it) * 10 + carry;
            *it = static_cast<uint8_t>(v & 0xFF);
            carry = v >> 8;
         }
         while (carry > 0) {
            bytes.insert(bytes.begin(), static_cast<uint8_t>(carry & 0xFF));
            carry >>= 8;
         }
      }

      if (bytes.empty()) {
         bytes.push_back(0);
      }

      // Room for the sign bit
      if (bytes[0] & 0x80) {
         bytes.insert(bytes.begin(), 0);
      }

      // Two's complement for negative values
      if (negative && !digits.empty()) {
         for (auto &b : bytes) {
            b = static_cast<uint8_t>(~b);
         }
         for (auto it = bytes.rbegin(); it != bytes.rend(); ++it) {
            if (++(*it) != 0) {
               break;
            }
         }
      }

      // Remove redundant sign bytes
      while (bytes.size() > 1 &&
         ((bytes[0] == 0x00 && !(bytes[1] & 0x80)) || (bytes[0] == 0xFF && (bytes[1] & 0x80)))) {
         bytes.erase(bytes.begin());
      }

      if (fixedSize > 0) {
         if (bytes.size() > fixedSize) {
            fail(path, "decimal \"" + text + "\" does not fit in fixed(" + std::to_string(fixedSize) + ")");
         }
         const uint8_t pad = (bytes[0] & 0x80) ? 0xFF : 0x00;
         bytes.insert(bytes.begin(), fixedSize - bytes.size(), pad);
      }

      return bytes;
   }

   // Date / time logical types (ISO-8601 strings)

   // Days since 1970-01-01 for a proleptic Gregorian date (H. Hinnant's algorithm)
   int64_t daysFromCivil(int64_t y, int64_t m, int64_t d)
   {
      y -= (m <= 2) ? 1 : 0;
      const int64_t era = (y >= 0 ? y : y - 399) / 400;
      const int64_t yoe = y - era * 400;
      const int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
      const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
      return era * 146097 + doe - 719468;
   }

   bool isLeapYear(int64_t y)
   {
      return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0);
   }

   // Small cursor-based parser for ISO-8601 dates and times
   class IsoParser
   {
   public:
      IsoParser(const std::string &text, const std::string &path) : m_text(text), m_path(path) {}

      bool atEnd() const { return m_pos >= m_text.size(); }
      char peek() const { return atEnd() ? '\0' : m_text[m_pos]; }

      void expect(char c)
      {
         if (peek() != c) {
            error();
         }
         ++m_pos;
      }

      int64_t number(size_t digits)
      {
         int64_t value = 0;
         for (size_t i = 0; i < digits; ++i) {
            const char c = peek();
            if (c < '0' || c > '9') {
               error();
            }
            value = value * 10 + (c - '0');
            ++m_pos;
         }
         return value;
      }

      // YYYY-MM-DD -> days since epoch
      int64_t date()
      {
         const int64_t y = number(4);
         expect('-');
         const int64_t m = number(2);
         expect('-');
         const int64_t d = number(2);

         static const int daysInMonth[] = { 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
         if (m < 1 || m > 12 || d < 1 || d > daysInMonth[m - 1] + ((m == 2 && isLeapYear(y)) ? 1 : 0)) {
            error();
         }
         return daysFromCivil(y, m, d);
      }

      // HH:MM[:SS[.fraction]] -> nanoseconds since midnight
      int64_t time()
      {
         const int64_t h = number(2);
         expect(':');
         const int64_t mi = number(2);
         int64_t s = 0;
         int64_t nanos = 0;

         if (peek() == ':') {
            ++m_pos;
            s = number(2);
            if (peek() == '.' || peek() == ',') {
               ++m_pos;
               int64_t scaleFactor = 100000000;
               size_t fracDigits = 0;
               while (peek() >= '0' && peek() <= '9') {
                  nanos += (peek() - '0') * scaleFactor;   // digits beyond nanoseconds are ignored
                  scaleFactor /= 10;
                  ++m_pos;
                  ++fracDigits;
               }
               if (fracDigits == 0) {
                  error();
               }
            }
         }

         if (h > 23 || mi > 59 || s > 59) {
            error();
         }
         return ((h * 60 + mi) * 60 + s) * 1000000000LL + nanos;
      }

      // Z | +HH:MM | -HH:MM | +HHMM | -HHMM -> offset in seconds (0 if absent)
      int64_t offset(bool &present)
      {
         present = !atEnd();
         if (!present) {
            return 0;
         }
         if (peek() == 'Z' || peek() == 'z') {
            ++m_pos;
            return 0;
         }

         const char sign = peek();
         if (sign != '+' && sign != '-') {
            error();
         }
         ++m_pos;
         const int64_t h = number(2);
         if (peek() == ':') {
            ++m_pos;
         }
         const int64_t m = number(2);
         if (h > 23 || m > 59) {
            error();
         }
         const int64_t seconds = (h * 60 + m) * 60;
         return (sign == '+') ? seconds : -seconds;
      }

      void end()
      {
         if (!atEnd()) {
            error();
         }
      }

      [[noreturn]] void error() const
      {
         fail(m_path, "invalid ISO-8601 value \"" + m_text + "\"");
      }

   private:
      const std::string &m_text;
      const std::string &m_path;
      size_t             m_pos = 0;
   };

   enum class TimeUnit { Millis, Micros, Nanos };

   int64_t fromNanos(int64_t seconds, int64_t nanos, TimeUnit unit)
   {
      switch (unit) {
      case TimeUnit::Millis: return seconds * 1000 + nanos / 1000000;
      case TimeUnit::Micros: return seconds * 1000000 + nanos / 1000;
      default:               return seconds * 1000000000 + nanos;
      }
   }

   // "YYYY-MM-DD" -> days since epoch
   int64_t parseIsoDate(const std::string &text, const std::string &path)
   {
      IsoParser p(text, path);
      const int64_t days = p.date();
      p.end();
      return days;
   }

   // "HH:MM[:SS[.fff]]" -> time of day
   int64_t parseIsoTime(const std::string &text, TimeUnit unit, const std::string &path)
   {
      IsoParser p(text, path);
      const int64_t nanos = p.time();
      p.end();
      return fromNanos(nanos / 1000000000, nanos % 1000000000, unit);
   }

   // "YYYY-MM-DD[T| ]HH:MM[:SS[.fff]][Z|+HH:MM]" -> time since epoch.
   // Without an offset the value is taken as UTC. Local timestamps
   // (local-timestamp-*) must not carry an offset.
   int64_t parseIsoTimestamp(const std::string &text, TimeUnit unit, bool local, const std::string &path)
   {
      IsoParser p(text, path);
      const int64_t days = p.date();

      int64_t timeNanos = 0;
      if (!p.atEnd()) {
         if (p.peek() != 'T' && p.peek() != 't' && p.peek() != ' ') {
            p.error();
         }
         p.expect(p.peek());
         timeNanos = p.time();
      }

      bool hasOffset = false;
      const int64_t offsetSec = p.offset(hasOffset);
      p.end();

      if (local && hasOffset) {
         fail(path, "a local timestamp must not have a time zone offset (\"" + text + "\")");
      }

      const int64_t seconds = days * 86400 + timeNanos / 1000000000 - offsetSec;
      return fromNanos(seconds, timeNanos % 1000000000, unit);
   }

   // JSON -> GenericDatum

   void fillDatum(avro::GenericDatum &datum, const avro::NodePtr &schemaNode, const json &j, const std::string &path);

   // Avro type name used by the JSON encoding of unions: {"<type name>": value}
   bool matchesUnionTypeName(const avro::NodePtr &branch, const std::string &key)
   {
      using namespace avro;

      if (branch->hasName()) {
         return branch->name().fullname() == key || branch->name().simpleName() == key;
      }

      switch (branch->type()) {
      case AVRO_NULL:   return key == "null";
      case AVRO_BOOL:   return key == "boolean";
      case AVRO_INT:    return key == "int";
      case AVRO_LONG:   return key == "long";
      case AVRO_FLOAT:  return key == "float";
      case AVRO_DOUBLE: return key == "double";
      case AVRO_STRING: return key == "string";
      case AVRO_BYTES:  return key == "bytes";
      case AVRO_ARRAY:  return key == "array";
      case AVRO_MAP:    return key == "map";
      default:          return false;
      }
   }

   // True if the branch type is the natural match for the JSON value type
   bool isNaturalBranch(const avro::NodePtr &branch, const json &j)
   {
      using namespace avro;

      const bool isDecimal = (logicalTypeOf(branch) == LogicalType::DECIMAL);

      switch (branch->type()) {
      case AVRO_NULL:   return j.is_null();
      case AVRO_BOOL:   return j.is_boolean();
      case AVRO_INT:
      case AVRO_LONG:   return j.is_number_integer();
      case AVRO_FLOAT:
      case AVRO_DOUBLE: return j.is_number_float();
      case AVRO_STRING:
      case AVRO_ENUM:   return j.is_string();
      case AVRO_BYTES:
      case AVRO_FIXED:  return isDecimal ? j.is_number() : j.is_string();
      case AVRO_ARRAY:  return j.is_array();
      case AVRO_RECORD:
      case AVRO_MAP:    return j.is_object();
      default:          return false;
      }
   }

   // Builds a union datum holding 'value' in branch 'branchIndex'
   avro::GenericDatum makeUnion(const avro::NodePtr &unionNode, size_t branchIndex, const avro::GenericDatum &value)
   {
      avro::GenericUnion u(unionNode);
      u.selectBranch(branchIndex);
      u.datum() = value;
      return avro::GenericDatum(unionNode, u);
   }

   // Union resolution:
   //   1. Avro JSON encoding {"<type name>": value} selects the branch explicitly.
   //   2. Otherwise the branches whose type naturally matches the JSON value
   //      are tried first (e.g. JSON string -> "string"), then the remaining
   //      branches (e.g. JSON string "5" -> "int"), in schema order.
   //   The first branch that converts without error is used.
   void fillUnion(avro::GenericDatum &datum, const avro::NodePtr &node, const json &j, const std::string &path)
   {
      std::vector<size_t> candidates;
      const json *value = &j;

      if (j.is_object() && j.size() == 1) {
         const std::string &key = j.begin().key();
         for (size_t i = 0; i < node->leaves(); ++i) {
            if (matchesUnionTypeName(resolve(node->leafAt(i)), key)) {
               candidates.push_back(i);
               value = &j.begin().value();
               break;
            }
         }
      }

      size_t naturalCount = 0;

      if (candidates.empty()) {
         for (size_t i = 0; i < node->leaves(); ++i) {
            if (isNaturalBranch(resolve(node->leafAt(i)), j)) {
               candidates.push_back(i);
            }
         }
         naturalCount = candidates.size();

         for (size_t i = 0; i < node->leaves(); ++i) {
            if (!isNaturalBranch(resolve(node->leafAt(i)), j) && resolve(node->leafAt(i))->type() != avro::AVRO_NULL) {
               candidates.push_back(i);
            }
         }
      }
      else {
         naturalCount = 1;
      }

      std::string firstError;

      for (size_t c = 0; c < candidates.size(); ++c) {
         const avro::NodePtr &branch = node->leafAt(candidates[c]);
         try {
            avro::GenericDatum branchDatum(branch);
            fillDatum(branchDatum, branch, *value, path);
            datum = makeUnion(node, candidates[c], branchDatum);
            return;
         }
         catch (const ConversionError &ex) {
            if (firstError.empty() && c < naturalCount) {
               firstError = ex.what();
            }
         }
      }

      if (!firstError.empty()) {
         throw ConversionError(firstError);
      }

      if (j.is_null()) {
         fail(path, "null is not allowed (the union has no \"null\" branch)");
      }

      fail(path, "value " + describe(j) + " does not match any branch of the union");
   }

   // Sets a record field that is absent from the JSON object:
   //   1. the field's "default" from the schema, if it has one;
   //   2. null, if the field is a union with a "null" branch;
   //   3. otherwise the field is required and an error is raised.
   void fillMissingField(avro::GenericDatum &field, const avro::NodePtr &recordNode, size_t index, const std::string &path)
   {
      using namespace avro;

      const NodePtr leaf = resolve(recordNode->leafAt(index));
      const GenericDatum &def = recordNode->defaultValueAt(index);

      // Fields without a default are stored as a plain null datum
      const bool hasDefault = def.isUnion() || def.type() != AVRO_NULL || leaf->type() == AVRO_NULL;

      if (hasDefault) {
         if (leaf->type() == AVRO_UNION && !def.isUnion()) {
            // The default of a union always belongs to its first branch
            field = makeUnion(leaf, 0, def);
         }
         else {
            field = def;
         }
         return;
      }

      if (leaf->type() == AVRO_UNION) {
         for (size_t i = 0; i < leaf->leaves(); ++i) {
            if (resolve(leaf->leafAt(i))->type() == AVRO_NULL) {
               field = makeUnion(leaf, i, GenericDatum());
               return;
            }
         }
      }

      fail(path, "missing required field (it has no default value in the schema)");
   }

   // Fills 'datum' (already constructed from 'schemaNode') with the JSON value.
   void fillDatum(avro::GenericDatum &datum, const avro::NodePtr &schemaNode, const json &j, const std::string &path)
   {
      using namespace avro;

      const NodePtr node = resolve(schemaNode);
      const LogicalType::Type logical = logicalTypeOf(node);

      if (j.is_null() && node->type() != AVRO_NULL && node->type() != AVRO_UNION) {
         fail(path, "null is not allowed for type " + toString(node->type()));
      }

      switch (node->type()) {
      case AVRO_NULL:
         if (!j.is_null()) {
            fail(path, "expected null, got " + describe(j));
         }
         return;

      case AVRO_BOOL:
         datum.value<bool>() = toBool(j, path);
         return;

      case AVRO_INT:
         if (j.is_string() && !isIntegerText(j.get_ref<const std::string &>())) {
            if (logical == LogicalType::DATE) {
               datum.value<int32_t>() = static_cast<int32_t>(parseIsoDate(j.get<std::string>(), path));
               return;
            }
            if (logical == LogicalType::TIME_MILLIS) {
               datum.value<int32_t>() = static_cast<int32_t>(parseIsoTime(j.get<std::string>(), TimeUnit::Millis, path));
               return;
            }
         }
         datum.value<int32_t>() = static_cast<int32_t>(toInteger(j, path, INT32_MIN, INT32_MAX, "int"));
         return;

      case AVRO_LONG:
         if (j.is_string() && !isIntegerText(j.get_ref<const std::string &>())) {
            const std::string &s = j.get_ref<const std::string &>();
            switch (logical) {
            case LogicalType::TIME_MICROS:
               datum.value<int64_t>() = parseIsoTime(s, TimeUnit::Micros, path);
               return;
            case LogicalType::TIMESTAMP_MILLIS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Millis, false, path);
               return;
            case LogicalType::TIMESTAMP_MICROS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Micros, false, path);
               return;
            case LogicalType::TIMESTAMP_NANOS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Nanos, false, path);
               return;
            case LogicalType::LOCAL_TIMESTAMP_MILLIS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Millis, true, path);
               return;
            case LogicalType::LOCAL_TIMESTAMP_MICROS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Micros, true, path);
               return;
            case LogicalType::LOCAL_TIMESTAMP_NANOS:
               datum.value<int64_t>() = parseIsoTimestamp(s, TimeUnit::Nanos, true, path);
               return;
            default:
               break;
            }
         }
         datum.value<int64_t>() = toInteger(j, path, INT64_MIN, INT64_MAX, "long");
         return;

      case AVRO_FLOAT: {
         const double d = toDouble(j, path, "float");
         if (std::isfinite(d) && std::fabs(d) > FLT_MAX) {
            fail(path, "value " + j.dump() + " is out of range for float");
         }
         datum.value<float>() = static_cast<float>(d);
         return;
      }

      case AVRO_DOUBLE:
         datum.value<double>() = toDouble(j, path, "double");
         return;

      case AVRO_STRING:
         // Numbers, booleans, objects and arrays are accepted as their JSON text
         datum.value<std::string>() = j.is_string() ? j.get<std::string>() : j.dump();
         return;

      case AVRO_BYTES: {
         std::vector<uint8_t> &bytes = datum.value<std::vector<uint8_t>>();
         if (logical == LogicalType::DECIMAL) {
            bytes = encodeDecimal(j, node->logicalType().precision(), node->logicalType().scale(), 0, path);
            return;
         }
         if (!j.is_string()) {
            fail(path, "expected bytes (string), got " + describe(j));
         }
         const std::string &s = j.get_ref<const std::string &>();
         bytes.assign(s.begin(), s.end());
         return;
      }

      case AVRO_FIXED: {
         std::vector<uint8_t> &bytes = datum.value<GenericFixed>().value();
         if (logical == LogicalType::DECIMAL) {
            bytes = encodeDecimal(j, node->logicalType().precision(), node->logicalType().scale(), node->fixedSize(), path);
            return;
         }
         if (!j.is_string()) {
            fail(path, "expected fixed (string), got " + describe(j));
         }
         const std::string &s = j.get_ref<const std::string &>();
         if (s.size() != node->fixedSize()) {
            fail(path, "fixed '" + node->name().fullname() + "' requires " + std::to_string(node->fixedSize()) +
               " bytes, got " + std::to_string(s.size()));
         }
         bytes.assign(s.begin(), s.end());
         return;
      }

      case AVRO_ENUM: {
         if (!j.is_string()) {
            fail(path, "expected enum symbol (string), got " + describe(j));
         }
         const std::string &symbol = j.get_ref<const std::string &>();
         size_t index = 0;
         if (!node->nameIndex(symbol, index)) {
            fail(path, "\"" + symbol + "\" is not a symbol of enum '" + node->name().fullname() + "'");
         }
         datum.value<GenericEnum>().set(symbol);
         return;
      }

      case AVRO_RECORD: {
         if (!j.is_object()) {
            fail(path, "expected object for record '" + node->name().fullname() + "', got " + describe(j));
         }
         GenericRecord &rec = datum.value<GenericRecord>();
         for (size_t i = 0; i < node->leaves(); ++i) {
            const std::string &name = node->nameAt(i);
            const std::string childPath = fieldPath(path, name);
            auto it = j.find(name);
            if (it != j.end()) {
               fillDatum(rec.fieldAt(i), node->leafAt(i), *it, childPath);
            }
            else {
               fillMissingField(rec.fieldAt(i), node, i, childPath);
            }
         }
         return;
      }

      case AVRO_ARRAY: {
         if (!j.is_array()) {
            fail(path, "expected array, got " + describe(j));
         }
         std::vector<GenericDatum> &items = datum.value<GenericArray>().value();
         const NodePtr &itemNode = node->leafAt(0);
         items.clear();
         items.reserve(j.size());
         for (size_t i = 0; i < j.size(); ++i) {
            GenericDatum item(itemNode);
            fillDatum(item, itemNode, j[i], indexPath(path, i));
            items.push_back(std::move(item));
         }
         return;
      }

      case AVRO_MAP: {
         if (!j.is_object()) {
            fail(path, "expected object for map, got " + describe(j));
         }
         auto &entries = datum.value<GenericMap>().value();
         const NodePtr &valueNode = node->leafAt(1);   // leaf 0 is the (string) key type
         entries.clear();
         entries.reserve(j.size());
         for (const auto &kv : j.items()) {
            GenericDatum item(valueNode);
            fillDatum(item, valueNode, kv.value(), path + "[\"" + kv.key() + "\"]");
            entries.emplace_back(kv.key(), std::move(item));
         }
         return;
      }

      case AVRO_UNION:
         fillUnion(datum, node, j, path);
         return;

      default:
         fail(path, "unsupported Avro type " + toString(node->type()));
      }
   }

} // anonymous namespace

// AvroSerializer
std::string AvroSerializer::getErrorMessage() const
{
   return m_errorMessage;
}

// Returns the compiled schema, compiling and caching it on first use.
// The cache is keyed by schema ID; the schema text is compared too, so a
// different schema under the same ID is recompiled instead of reused.
const avro::ValidSchema &AvroSerializer::compileSchema(int32_t schemaId, const std::string &schemaStr)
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
      const avro::ValidSchema &validSchema = compileSchema(schemaId, schemaStr);
      const avro::NodePtr rootNode = resolve(validSchema.root());

      // Parse the payload.
      // A RECORD root always requires a proper JSON object.
      // Any other root type (e.g. a bare "string"/"int"/... schema, typically
      // used for message keys) also accepts a raw, unquoted value — e.g. key
      // text "order-42" against a "string" schema does not need to be
      // pre-quoted as "\"order-42\"".
      json j;

      try {
         j = json::parse(jsonPayload);
      }
      catch (const json::parse_error &ex) {
         if (rootNode->type() == avro::AVRO_RECORD) {
            m_errorMessage = "JSON parse error: " + std::string(ex.what());
            return false;
         }
         // Non-record root: treat the raw text as a literal scalar value.
         j = json(jsonPayload);
      }

      // For a string root, text that happens to be valid JSON but not a JSON
      // string (e.g. "1.50" or "true") is kept verbatim instead of being
      // reformatted ("1.5").
      if (rootNode->type() == avro::AVRO_STRING && !j.is_string()) {
         j = json(jsonPayload);
      }

      if (rootNode->type() == avro::AVRO_RECORD && !j.is_object()) {
         m_errorMessage = "JSON payload must be a JSON object.";
         return false;
      }

      // Build the GenericDatum from the JSON, guided by the schema
      avro::GenericDatum datum(validSchema);
      fillDatum(datum, validSchema.root(), j, "");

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
   catch (const ConversionError &ex) {
      m_errorMessage = "Invalid value at " + std::string(ex.what());
      return false;
   }
   catch (const std::exception &ex) {
      m_errorMessage = "AvroSerializer error: " + std::string(ex.what());
      return false;
   }

   return true;
}
