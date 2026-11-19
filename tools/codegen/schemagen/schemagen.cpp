// schemagen: reads profiles/records/*.yaml, validates it and writes the committed outputs (DES-011, REQ-024).
//   schemagen --schema-dir DIR --out DIR [--ddl-out DIR]   (the DDL goes to --ddl-out, else to --out)
//   schemagen --check-compat OLD.json NEWDIR      (exit 1 on a breaking change)
// Output is deterministic: stable order, no timestamps.
#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

struct TypeInfo {
  const char *name, *enum_name, *cpp, *pg, *cql, *parquet, *parquet_logical, *hdf5;
};
// Scalar logical types and their mappings. `extras` and `list<>` are handled separately.
const TypeInfo kTypes[] = {
    {"bool", "HL7C_T_BOOL", "bool", "BOOLEAN", "boolean", "BOOLEAN", "", "H5T_STD_U8LE"},
    {"int8", "HL7C_T_INT8", "int8_t", "SMALLINT", "tinyint", "INT32", "INT(8,true)", "H5T_STD_I8LE"},
    {"int16", "HL7C_T_INT16", "int16_t", "SMALLINT", "smallint", "INT32", "INT(16,true)", "H5T_STD_I16LE"},
    {"int32", "HL7C_T_INT32", "int32_t", "INTEGER", "int", "INT32", "", "H5T_STD_I32LE"},
    {"int64", "HL7C_T_INT64", "int64_t", "BIGINT", "bigint", "INT64", "", "H5T_STD_I64LE"},
    {"float32", "HL7C_T_FLOAT32", "float", "REAL", "float", "FLOAT", "", "H5T_IEEE_F32LE"},
    {"float64", "HL7C_T_FLOAT64", "double", "DOUBLE PRECISION", "double", "DOUBLE", "", "H5T_IEEE_F64LE"},
    {"string", "HL7C_T_STRING", "std::string", "TEXT", "text", "BYTE_ARRAY", "STRING", "H5T_C_S1(UTF-8,variable)"},
    {"bytes", "HL7C_T_BYTES", "std::vector<uint8_t>", "BYTEA", "blob", "BYTE_ARRAY", "", "vlen(H5T_STD_U8LE)"},
    {"timestamp_ns", "HL7C_T_TIMESTAMP_NS", "int64_t", "BIGINT", "bigint", "INT64", "TIMESTAMP(NANOS,UTC)",
     "H5T_STD_I64LE"},
    // Added after the first ten, which keep their enum values (LIST and EXTRAS follow them, so the later scalars come last).
    {"uint8", "HL7C_T_UINT8", "uint8_t", "SMALLINT", "smallint", "INT32", "INT(8,false)", "H5T_STD_U8LE"},
    {"uint16", "HL7C_T_UINT16", "uint16_t", "INTEGER", "int", "INT32", "INT(16,false)", "H5T_STD_U16LE"},
    // uint32: ABI 6 additive (owner 2026-11-08, ISS-212): the nm_u32 plan target
    {"uint32", "HL7C_T_UINT32", "uint32_t", "BIGINT", "bigint", "INT32", "INT(32,false)", "H5T_STD_U32LE"},
};
constexpr std::size_t kTypesBeforeList = 10;

const TypeInfo* scalar(const std::string& n) {
  for (const auto& t : kTypes)
    if (n == t.name) return &t;
  return nullptr;
}

struct Field {
  std::string name, type, doc, unit;
  bool nullable = false;
  std::string elem;  // list<T>: T, else empty
  std::string source;  // frugal: ISS-234  the HL7 field the column is filled from (Q5; grammar: profiles/records/common.yaml), empty = none
  bool is_list() const { return !elem.empty(); }
  bool is_extras() const { return type == "extras"; }
};
struct Kind {
  std::string name;
  int group = 0;  // index of the shared column group (0 = `common`, then common.yaml `groups` in order)
  int record_version = 0;
  std::vector<Field> cols;
  std::vector<std::string> pk;  // the kind's own `primary_key` (ISS-146: message_* kinds have no seq), else common.yaml's
};
struct Schema {
  int version = 0;
  std::vector<std::string> pk;
  std::vector<Kind> kinds;
};

// The fixed Extra struct (DES-010), flattened into child columns by the batch.
const Field kExtra[] = {
    {"segment", "string", "", "", false, "", ""}, {"set_id", "int32", "", "", false, "", ""},
    {"field", "int32", "", "", false, "", ""},    {"repetition", "int32", "", "", false, "", ""},
    {"component", "int32", "", "", false, "", ""}, {"subcomponent", "int32", "", "", false, "", ""},
    {"raw", "bytes", "", "", false, "", ""},
};

[[noreturn]] void fail(const std::string& file, const std::string& msg) {
  throw std::runtime_error(file + ": " + msg);
}

bool valid_name(const std::string& s) {
  if (s.empty() || !std::islower(static_cast<unsigned char>(s[0]))) return false;
  for (char c : s)
    if (!(std::islower(static_cast<unsigned char>(c)) || std::isdigit(static_cast<unsigned char>(c)) || c == '_'))
      return false;
  return true;
}

// frugal: ISS-234  `source:` grammar (profiles/records/common.yaml): SEG-N, SEG-N[1] or SEG-N.C, optionally followed by " inexact";
// SEG = an upper-case letter and two upper-case letters or digits, N and C positive decimals
bool valid_source(const std::string& s) {
  std::size_t i = 0;
  const auto up = [&](bool digit) {
    if (i >= s.size()) return false;
    const unsigned char c = static_cast<unsigned char>(s[i]);
    if (!(std::isupper(c) || (digit && std::isdigit(c)))) return false;
    ++i;
    return true;
  };
  const auto num = [&] {
    if (i >= s.size() || s[i] < '1' || s[i] > '9') return false;
    while (i < s.size() && std::isdigit(static_cast<unsigned char>(s[i]))) ++i;
    return true;
  };
  if (!up(false) || !up(true) || !up(true) || i >= s.size() || s[i++] != '-' || !num()) return false;
  if (s.compare(i, 3, "[1]") == 0) i += 3;
  else if (i < s.size() && s[i] == '.' && (++i, !num())) return false;
  if (s.compare(i, std::string::npos, " inexact") == 0) i = s.size();
  return i == s.size();
}

void check_keys(const YAML::Node& n, const std::set<std::string>& allowed, const std::string& file) {
  for (auto it = n.begin(); it != n.end(); ++it) {
    auto k = it->first.as<std::string>();
    if (!allowed.count(k)) fail(file, "unknown key '" + k + "'");
  }
}

Field parse_field(const YAML::Node& n, const std::string& file) {
  if (!n.IsMap()) fail(file, "field entry is not a map");
  check_keys(n, {"name", "type", "nullable", "doc", "unit", "source"}, file);
  Field f;
  if (!n["name"] || !n["type"]) fail(file, "field needs name and type");
  f.name = n["name"].as<std::string>();
  f.type = n["type"].as<std::string>();
  f.nullable = n["nullable"] ? n["nullable"].as<bool>() : false;
  f.doc = n["doc"] ? n["doc"].as<std::string>() : "";
  f.unit = n["unit"] ? n["unit"].as<std::string>() : "";
  f.source = n["source"] ? n["source"].as<std::string>() : "";
  if (!valid_name(f.name)) fail(file, "bad column name '" + f.name + "'");
  if (!f.source.empty() && !valid_source(f.source)) fail(file, "column '" + f.name + "': bad source '" + f.source + "'");
  if (f.type.rfind("list<", 0) == 0 && f.type.back() == '>') {
    f.elem = f.type.substr(5, f.type.size() - 6);
    if (!scalar(f.elem)) fail(file, "column '" + f.name + "': list element must be a scalar type");
  } else if (f.type == "extras") {
    if (f.nullable) fail(file, "column '" + f.name + "': extras cannot be nullable (empty list means none)");
  } else if (!scalar(f.type)) {
    fail(file, "column '" + f.name + "': unknown type '" + f.type + "'");
  }
  return f;
}

int parse_version(const YAML::Node& n, const char* key, const std::string& file) {
  if (!n[key]) fail(file, std::string("missing ") + key);
  int v = n[key].as<int>();
  if (v < 1) fail(file, std::string(key) + " must be >= 1");
  return v;
}

void validate_kind(const Kind& k, const std::string& file) {
  std::set<std::string> seen;
  for (size_t i = 0; i < k.cols.size(); ++i) {
    const Field& f = k.cols[i];
    if (!seen.insert(f.name).second) fail(file, "duplicate column '" + f.name + "' in " + k.name);
    if (f.is_extras() && i + 1 != k.cols.size()) fail(file, "extras must be the last column of " + k.name);
  }
}

const std::vector<std::string>& pk_of(const Schema& s, const Kind& k) { return k.pk.empty() ? s.pk : k.pk; }

// frugal: DES-011
// frugal: REQ-024
Schema load(const fs::path& dir) {
  Schema s;
  const std::string cf = (dir / "common.yaml").string();
  if (!fs::exists(cf)) fail(cf, "missing");
  YAML::Node common = YAML::LoadFile(cf);
  check_keys(common, {"schema_version", "primary_key", "common", "groups", "trailer"}, cf);
  s.version = parse_version(common, "schema_version", cf);
  if (common["primary_key"])
    for (const auto& n : common["primary_key"]) s.pk.push_back(n.as<std::string>());
  std::vector<Field> head, tail;
  if (common["common"])
    for (const auto& n : common["common"]) head.push_back(parse_field(n, cf));
  // Named column groups (REQ-068: bed_common, patient_common): a kind file picks one with `common: NAME` instead of `common`.
  // Kinds are ordered by group, then by name, so a group's kinds never renumber the kinds of an earlier group.
  std::vector<std::string> gnames{"common"};
  std::vector<std::vector<Field>> heads{head};
  if (const YAML::Node groups = common["groups"]) {
    if (!groups.IsMap()) fail(cf, "groups is not a map");
    for (auto it = groups.begin(); it != groups.end(); ++it) {
      const std::string g = it->first.as<std::string>();
      if (!valid_name(g) || std::find(gnames.begin(), gnames.end(), g) != gnames.end()) fail(cf, "bad group name '" + g + "'");
      std::vector<Field> cols;
      const YAML::Node list = it->second;  // it-> is a proxy: keep the node alive for the loop
      for (const auto& n : list) cols.push_back(parse_field(n, cf));
      gnames.push_back(g);
      heads.push_back(std::move(cols));
    }
  }
  if (common["trailer"])
    for (const auto& n : common["trailer"]) tail.push_back(parse_field(n, cf));

  std::vector<fs::path> files;
  for (const auto& e : fs::directory_iterator(dir))
    if (e.path().extension() == ".yaml" && e.path().filename() != "common.yaml") files.push_back(e.path());
  std::sort(files.begin(), files.end());
  for (const auto& p : files) {
    const std::string f = p.string();
    YAML::Node n = YAML::LoadFile(f);
    check_keys(n, {"schema_version", "kind", "common", "record_version", "primary_key", "fields"}, f);
    if (parse_version(n, "schema_version", f) != s.version) fail(f, "schema_version differs from common.yaml");
    Kind k;
    if (!n["kind"]) fail(f, "missing kind");
    k.name = n["kind"].as<std::string>();
    if (!valid_name(k.name)) fail(f, "bad kind name");
    k.record_version = parse_version(n, "record_version", f);
    if (n["common"]) {
      const auto g = std::find(gnames.begin(), gnames.end(), n["common"].as<std::string>());
      if (g == gnames.end()) fail(f, "unknown column group");
      k.group = static_cast<int>(g - gnames.begin());
    }
    k.cols = heads[static_cast<std::size_t>(k.group)];
    if (n["primary_key"])
      for (const auto& pn : n["primary_key"]) k.pk.push_back(pn.as<std::string>());
    if (n["fields"])
      for (const auto& fn : n["fields"]) k.cols.push_back(parse_field(fn, f));
    // frugal: ISS-144: the trailer (extras) belongs to the `common` kinds; the named groups carry no positional extras
    if (k.group == 0) k.cols.insert(k.cols.end(), tail.begin(), tail.end());
    validate_kind(k, f);
    s.kinds.push_back(std::move(k));
  }
  std::sort(s.kinds.begin(), s.kinds.end(),
            [](const Kind& a, const Kind& b) { return a.group != b.group ? a.group < b.group : a.name < b.name; });
  std::set<std::string> knames;
  for (const auto& k : s.kinds)
    if (!knames.insert(k.name).second) fail(cf, "duplicate kind '" + k.name + "'");
  if (s.kinds.empty()) fail(cf, "no kinds");
  for (const auto& k : s.kinds)
    for (const auto& pk : pk_of(s, k)) {
      auto it = std::find_if(k.cols.begin(), k.cols.end(), [&](const Field& f) { return f.name == pk; });
      if (it == k.cols.end() || it->nullable || it->is_list() || it->is_extras())
        fail(cf, "primary_key column '" + pk + "' must be a non-nullable scalar in " + k.name);
    }
  return s;
}

// ---- emit helpers ----------------------------------------------------------------------------
std::string upper(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  return s;
}
std::string camel(const std::string& s) {
  std::string r;
  bool up = true;
  for (char c : s) {
    if (c == '_') {
      up = true;
    } else {
      r += up ? static_cast<char>(std::toupper(static_cast<unsigned char>(c))) : c;
      up = false;
    }
  }
  return r;
}
std::string jstr(const std::string& s) {
  std::string r = "\"";
  for (char c : s) {
    if (c == '"' || c == '\\') {
      r += '\\';
      r += c;
    } else if (static_cast<unsigned char>(c) < 0x20) {
      char b[8];
      std::snprintf(b, sizeof b, "\\u%04x", c);
      r += b;
    } else {
      r += c;
    }
  }
  return r + "\"";
}
std::string enum_of(const Field& f) { return f.is_list() ? "HL7C_T_LIST" : f.is_extras() ? "HL7C_T_EXTRAS" : scalar(f.type)->enum_name; }
std::string elem_enum_of(const Field& f) { return f.is_list() ? scalar(f.elem)->enum_name : enum_of(f); }

std::string cpp_scalar(const Field& f) {
  if (f.is_extras()) return "std::vector<Extra>";
  if (f.is_list()) return std::string("std::vector<") + scalar(f.elem)->cpp + ">";
  return scalar(f.type)->cpp;
}

std::string physical_json(const Field& f) {
  std::ostringstream o;
  if (f.is_extras()) {
    o << "{\"encoding\":\"list_of_struct\",\"parquet\":\"LIST<STRUCT<extra_fields>>\",\"hdf5\":\"vlen(compound(extra_fields))\"}";
    return o.str();
  }
  const TypeInfo* t = scalar(f.is_list() ? f.elem : f.type);
  o << "{\"encoding\":" << jstr(f.is_list() ? "list" : "scalar") << ",\"parquet\":" << jstr(t->parquet)
    << ",\"parquet_logical\":" << jstr(t->parquet_logical) << ",\"hdf5\":" << jstr(t->hdf5) << "}";
  return o.str();
}

std::string col_json(const Field& f, const char* indent) {
  std::ostringstream o;
  o << indent << "{\"name\":" << jstr(f.name) << ",\"type\":" << jstr(f.type)
    << ",\"nullable\":" << (f.nullable ? "true" : "false") << ",\"doc\":" << jstr(f.doc)
    << ",\"unit\":" << jstr(f.unit) << ",\"physical\":" << physical_json(f) << "}";
  return o.str();
}

std::string emit_json(const Schema& s) {
  std::ostringstream o;
  o << "{\n  \"schema_version\": " << s.version << ",\n  \"primary_key\": [";
  for (size_t i = 0; i < s.pk.size(); ++i) o << (i ? "," : "") << jstr(s.pk[i]);
  o << "],\n  \"extra_fields\": [\n";
  for (size_t i = 0; i < std::size(kExtra); ++i) o << col_json(kExtra[i], "    ") << (i + 1 < std::size(kExtra) ? ",\n" : "\n");
  o << "  ],\n  \"kinds\": [\n";
  for (size_t k = 0; k < s.kinds.size(); ++k) {
    const Kind& kd = s.kinds[k];
    o << "    {\"name\": " << jstr(kd.name) << ", \"record_version\": " << kd.record_version;
    if (!kd.pk.empty()) {  // only a kind with its own key: the existing kinds' text is unchanged
      o << ", \"primary_key\": [";
      for (size_t i = 0; i < kd.pk.size(); ++i) o << (i ? "," : "") << jstr(kd.pk[i]);
      o << "]";
    }
    o << ", \"columns\": [\n";
    for (size_t i = 0; i < kd.cols.size(); ++i) o << col_json(kd.cols[i], "      ") << (i + 1 < kd.cols.size() ? ",\n" : "\n");
    o << "    ]}" << (k + 1 < s.kinds.size() ? ",\n" : "\n");
  }
  o << "  ]\n}\n";
  return o.str();
}

std::string emit_c_header(const Schema& s) {
  std::ostringstream o;
  o << "/* Generated by schemagen from the schema YAML files. Do not edit. */\n"
       "#ifndef HL7CORE_SCHEMA_H\n#define HL7CORE_SCHEMA_H\n\n"
       "#define HL7C_SCHEMA_VERSION "
    << s.version << "\n\n/* Logical column types. LIST: elem_type gives the element. EXTRAS: list of the fixed Extra struct. */\n"
       "typedef enum hl7c_type {\n";
  int n = 0;
  for (std::size_t i = 0; i < kTypesBeforeList; ++i) o << "  " << kTypes[i].enum_name << " = " << n++ << ",\n";
  o << "  HL7C_T_LIST = " << n << ",\n  HL7C_T_EXTRAS = " << n + 1 << ",\n";
  n += 2;
  for (std::size_t i = kTypesBeforeList; i < std::size(kTypes); ++i)
    o << "  " << kTypes[i].enum_name << " = " << n++ << (i + 1 < std::size(kTypes) ? ",\n" : "\n");
  // frugal: ISS-208  R22: the output layouts are records (hl7c_record); "kind" is the profile's message kind
  o << "} hl7c_type;\n\n/* Record layouts (one per schema YAML file), ids by column group, then name. */\ntypedef enum hl7c_record {\n";
  for (size_t i = 0; i < s.kinds.size(); ++i) o << "  HL7C_RECORD_" << upper(s.kinds[i].name) << " = " << i << ",\n";
  o << "  HL7C_RECORD_COUNT = " << s.kinds.size() << "\n} hl7c_record;\n\n#endif\n";
  return o.str();
}

// frugal: ISS-226  (also emits the column indexes and the bed field tables)
std::string emit_records(const Schema& s, const std::string& json) {
  std::ostringstream o;
  o << "// Generated by schemagen from profiles/records/*.yaml. Do not edit.\n#pragma once\n\n"
       "#include <array>\n#include <cstddef>\n#include <cstdint>\n#include <optional>\n#include <string>\n#include <vector>\n\n"
       "#include \"hl7core/generated/records/hl7core_schema.h\"\n\nnamespace hl7core::schema {\n\n"
       "inline constexpr int schema_version = "
    << s.version
    << ";\n\n// elem == type except for LIST, where it is the element type.\n"
       "struct ColumnDesc {\n  const char* name;\n  hl7c_type type;\n  hl7c_type elem;\n  bool nullable;\n};\n\n"
       "struct KindDesc {\n  const char* name;\n  int record_version;\n  const ColumnDesc* columns;\n  std::size_t column_count;\n};\n\n"
       "// The fixed Extra struct, stored as child columns of an EXTRAS column (DES-010).\n"
       "inline constexpr ColumnDesc extra_columns[] = {\n";
  for (const auto& f : kExtra) o << "    {\"" << f.name << "\", " << enum_of(f) << ", " << enum_of(f) << ", false},\n";
  o << "};\n\nstruct Extra {\n";
  for (const auto& f : kExtra) o << "  " << scalar(f.type)->cpp << " " << f.name << ";\n";
  o << "};\n\n";
  // frugal: ISS-225  the hl7c_type names in enumerator order (the schema.json type names; HL7C_ENUM_TYPE of hl7c_enum_name)
  o << "inline constexpr const char* type_names[] = {";
  {
    bool first = true;
    const auto put = [&](const char* n) {
      o << (first ? "\"" : ", \"") << n << "\"";
      first = false;
    };
    for (std::size_t i = 0; i < kTypesBeforeList; ++i) put(kTypes[i].name);
    put("list");
    put("extras");
    for (std::size_t i = kTypesBeforeList; i < std::size(kTypes); ++i) put(kTypes[i].name);
  }
  o << "};\ninline constexpr std::size_t type_count = sizeof type_names / sizeof type_names[0];\n\n";
  for (const auto& k : s.kinds) {
    o << "inline constexpr ColumnDesc " << k.name << "_columns[] = {\n";
    for (const auto& f : k.cols)
      o << "    {\"" << f.name << "\", " << enum_of(f) << ", " << elem_enum_of(f) << ", " << (f.nullable ? "true" : "false") << "},\n";
    o << "};\n\n";
  }
  o << "inline constexpr KindDesc kinds[] = {\n";
  for (const auto& k : s.kinds)
    o << "    {\"" << k.name << "\", " << k.record_version << ", " << k.name << "_columns, sizeof " << k.name
      << "_columns / sizeof " << k.name << "_columns[0]},\n";
  o << "};\n\n";
  // frugal: ISS-226  column indexes: per record `col::<record>::<column>`, and the union field table of the bed builder
  o << "inline constexpr std::size_t kRecordCount = " << s.kinds.size() << ";\n\nnamespace col {\n";
  for (const auto& k : s.kinds) {
    o << "namespace " << k.name << " {\n";
    for (std::size_t c = 0; c < k.cols.size(); ++c) o << "inline constexpr std::size_t " << k.cols[c].name << " = " << c << ";\n";
    o << "}  // namespace " << k.name << "\n";
  }
  o << "}  // namespace col\n\n";
  std::vector<std::string> fields;  // every column name across the records, first seen first
  for (const auto& k : s.kinds)
    for (const auto& f : k.cols)
      if (std::find(fields.begin(), fields.end(), f.name) == fields.end()) fields.push_back(f.name);
  o << "// One enumerator per distinct column name over all records (the bed builder writes by field, not by record).\n"
       "enum Field : std::size_t {\n";
  for (const auto& n : fields) o << "  f_" << n << ",\n";
  o << "  kFieldCount\n};\ninline constexpr std::size_t kNoCol = static_cast<std::size_t>(-1);\n"
       "inline constexpr const char* field_names[kFieldCount] = {";
  for (std::size_t i = 0; i < fields.size(); ++i) o << (i ? ", \"" : "\"") << fields[i] << "\"";
  o << "};\n// field_pos[record][field] = the column index in that record, kNoCol when the record has no such column;\n"
       "// field_of[record][column] = its field (kNoCol past the record's last column).\n"
       "inline constexpr std::array<std::array<std::size_t, kFieldCount>, kRecordCount> field_pos = {{\n";
  for (const auto& k : s.kinds) {
    o << "    {{";
    for (std::size_t i = 0; i < fields.size(); ++i) {
      std::size_t c = 0;
      while (c < k.cols.size() && k.cols[c].name != fields[i]) ++c;
      o << (i ? ", " : "");
      if (c < k.cols.size()) o << c;
      else o << "kNoCol";
    }
    o << "}},\n";
  }
  o << "}};\ninline constexpr std::array<std::array<std::size_t, kFieldCount>, kRecordCount> field_of = {{\n";
  for (const auto& k : s.kinds) {
    o << "    {{";
    for (std::size_t c = 0; c < fields.size(); ++c) {
      o << (c ? ", " : "");
      if (c < k.cols.size()) o << "f_" << k.cols[c].name;
      else o << "kNoCol";
    }
    o << "}},\n";
  }
  o << "}};\n";
  // frugal: ISS-234  Q5: the `source:` key of each column (the site layer binds sourced columns to ParsePlanExtractor items)
  std::size_t maxc = 0;
  for (const auto& k : s.kinds) maxc = std::max(maxc, k.cols.size());
  o << "// column_source[record][column] = the column's `source:` in its record YAML (grammar: profiles/records/common.yaml), nullptr when\n"
       "// it has none (the site layer derives the value) or past the record's last column.\n"
       "inline constexpr std::size_t kMaxColumns = " << maxc << ";\n"
       "inline constexpr std::array<std::array<const char*, kMaxColumns>, kRecordCount> column_source = {{\n";
  for (const auto& k : s.kinds) {
    o << "    {{";
    for (std::size_t c = 0; c < maxc; ++c) {
      o << (c ? ", " : "");
      if (c < k.cols.size() && !k.cols[c].source.empty()) o << "\"" << k.cols[c].source << "\"";
      else o << "nullptr";
    }
    o << "}},\n";
  }
  o << "}};\n\n";
  for (const auto& k : s.kinds) {
    o << "struct " << camel(k.name) << "Row {\n";
    for (const auto& f : k.cols) {
      std::string t = cpp_scalar(f);
      o << "  " << (f.nullable ? "std::optional<" + t + ">" : t) << " " << f.name << "{};\n";
    }
    o << "};\n\n";
  }
  o << "// The same text as schema.json beside this header, for the C ABI (hl7c_schema_json).\n"
       "inline constexpr char schema_json[] = R\"hl7json(" << json << ")hl7json\";\n\n}  // namespace hl7core::schema\n";
  return o.str();
}

std::string emit_postgres(const Schema& s) {
  std::ostringstream o;
  o << "-- Generated by schemagen from profiles/records/*.yaml. Do not edit.\n"
       "-- timestamp_ns columns are BIGINT nanoseconds since the UTC epoch; extras is JSONB (raw bytes as hex).\n";
  for (const auto& k : s.kinds) {
    o << "\nCREATE TABLE " << k.name << " (\n";
    for (const auto& f : k.cols) {
      std::string t = f.is_extras() ? "JSONB" : std::string(scalar(f.is_list() ? f.elem : f.type)->pg) + (f.is_list() ? "[]" : "");
      o << "  " << f.name << " " << t << (f.nullable ? "" : " NOT NULL") << ",\n";
    }
    o << "  PRIMARY KEY (";
    const auto& pk = pk_of(s, k);
    for (size_t i = 0; i < pk.size(); ++i) o << (i ? ", " : "") << pk[i];
    o << ")\n);\n";
  }
  return o.str();
}

std::string emit_cql(const Schema& s) {
  std::ostringstream o;
  o << "-- Generated by schemagen from profiles/records/*.yaml. Do not edit.\n"
       "-- timestamp_ns columns are bigint nanoseconds since the UTC epoch.\n";
  for (const auto& k : s.kinds) {
    o << "\nCREATE TABLE " << k.name << " (\n";
    for (const auto& f : k.cols) {
      std::string t = f.is_extras() ? "list<frozen<tuple<text,int,int,int,int,int,blob>>>"
                      : f.is_list() ? std::string("list<") + scalar(f.elem)->cql + ">"
                                    : scalar(f.type)->cql;
      o << "  " << f.name << " " << t << ",\n";
    }
    o << "  PRIMARY KEY (";
    const auto& pk = pk_of(s, k);
    for (size_t i = 0; i < pk.size(); ++i) o << (i ? ", " : "") << pk[i];
    o << ")\n);\n";
  }
  return o.str();
}

void write_file(const fs::path& p, const std::string& text) {
  std::ofstream f(p, std::ios::binary);
  f << text;
  if (!f) fail(p.string(), "cannot write");
}

// ---- compatibility check ---------------------------------------------------------------------
int check_compat(const std::string& old_json, const fs::path& new_dir) {
  YAML::Node old = YAML::LoadFile(old_json);  // JSON is a YAML subset
  Schema nw = load(new_dir);
  std::vector<std::string> bad;
  if (nw.version < old["schema_version"].as<int>()) bad.push_back("schema_version decreased");

  std::map<std::string, const Kind*> nk;
  for (const auto& k : nw.kinds) nk[k.name] = &k;
  for (const auto& ok : old["kinds"]) {
    const std::string kn = ok["name"].as<std::string>();
    auto it = nk.find(kn);
    if (it == nk.end()) {
      bad.push_back("kind removed: " + kn);
      continue;
    }
    const Kind& k = *it->second;
    std::map<std::string, const Field*> nc;
    for (const auto& f : k.cols) nc[f.name] = &f;
    std::set<std::string> oldnames;
    for (const auto& oc : ok["columns"]) {
      const std::string cn = oc["name"].as<std::string>();
      oldnames.insert(cn);
      auto ci = nc.find(cn);
      if (ci == nc.end()) {
        bad.push_back(kn + "." + cn + ": removed or renamed");
        continue;
      }
      if (ci->second->type != oc["type"].as<std::string>()) bad.push_back(kn + "." + cn + ": type changed");
      if (oc["nullable"].as<bool>() && !ci->second->nullable) bad.push_back(kn + "." + cn + ": made non-nullable");
    }
    bool added = false;
    for (const auto& f : k.cols)
      if (!oldnames.count(f.name)) {
        added = true;
        if (!f.nullable) bad.push_back(kn + "." + f.name + ": new column must be nullable");
      }
    int orv = ok["record_version"].as<int>();
    if (k.record_version < orv) bad.push_back(kn + ": record_version decreased");
    if (added && k.record_version <= orv) bad.push_back(kn + ": columns added but record_version not increased");
  }
  for (const auto& b : bad) std::fprintf(stderr, "incompatible: %s\n", b.c_str());
  if (bad.empty()) std::puts("compatible");
  return bad.empty() ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> a(argv + 1, argv + argc);
  try {
    if (a.size() == 3 && a[0] == "--check-compat") return check_compat(a[1], a[2]);
    if ((a.size() == 4 || (a.size() == 6 && a[4] == "--ddl-out")) && a[0] == "--schema-dir" && a[2] == "--out") {
      Schema s = load(a[1]);
      fs::path out = a[3];
      fs::path ddl = a.size() == 6 ? fs::path(a[5]) : out;
      fs::create_directories(out);
      fs::create_directories(ddl);
      std::string json = emit_json(s);
      write_file(out / "schema.json", json);
      write_file(out / "hl7core_schema.h", emit_c_header(s));
      write_file(out / "records.hpp", emit_records(s, json));
      write_file(ddl / "postgres.sql", emit_postgres(s));
      write_file(ddl / "cql.cql", emit_cql(s));
      return 0;
    }
  } catch (const std::exception& e) {
    std::fprintf(stderr, "schemagen: %s\n", e.what());
    return 1;
  }
  std::fputs("usage: schemagen --schema-dir DIR --out DIR [--ddl-out DIR] | --check-compat OLD.json NEWDIR\n", stderr);
  return 2;
}
