// libprotoc, the library protoc is built on, compiles the protos as protoc does, and this gives
// it a C interface for src/ffi.rs. It sets up the descriptor pool and runs the checks after
// parsing as protoc's command line does, and encodes the files as protoc encodes them for
// generators and --descriptor_set_out.
//
// The checks after parsing are protoc's own, from
// src/google/protobuf/compiler/command_line_interface.cc of protobuf, which leaves them out of its
// library. Its license is in THIRD-PARTY-LICENSES:
//
//   Protocol Buffers - Google's data interchange format
//   Copyright 2008 Google Inc.  All rights reserved.
//
//   Use of this source code is governed by a BSD-style
//   license that can be found in the LICENSE file or at
//   https://developers.google.com/open-source/licenses/bsd

#include <climits>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/types/optional.h"
#include "google/protobuf/compiler/code_generator.h"
#include "google/protobuf/compiler/importer.h"
#include "google/protobuf/compiler/retention.h"
#include "google/protobuf/descriptor.h"
#include "google/protobuf/descriptor.pb.h"
#include "google/protobuf/descriptor_visitor.h"
#include "google/protobuf/dynamic_message.h"
#include "google/protobuf/feature_resolver.h"
#include "google/protobuf/io/coded_stream.h"
#include "google/protobuf/io/zero_copy_stream.h"
#include "google/protobuf/io/zero_copy_stream_impl_lite.h"
#include "google/protobuf/message.h"
#include "google/protobuf/repeated_field.h"
#include "google/protobuf/stubs/common.h"

namespace gp = ::google::protobuf;
using gp::compiler::MultiFileErrorCollector;
using gp::compiler::SourceTree;
using gp::compiler::SourceTreeDescriptorDatabase;

extern "C" {

// Bytes that the other side owns.
struct libprotoc_shim_slice {
  const char* data;
  size_t len;
};

// Opens the file `name`: returns 0 with its content in `*content`, 1 when there is no such file,
// or 2 with the reason it can't be read in `*content`. `*content` needs to stay valid only until
// the function is called again.
typedef int (*libprotoc_shim_open_fn)(void* context, libprotoc_shim_slice name,
                               libprotoc_shim_slice* content);

// An error or warning. `line` and `column` count from 0, and are -1 when it has no location.
struct libprotoc_shim_diagnostic {
  int warning;
  libprotoc_shim_slice file;
  int line;
  int column;
  libprotoc_shim_slice message;
};

}  // extern "C"

// The outcome of libprotoc_shim_compile.
struct libprotoc_shim_compilation {
  struct Diagnostic {
    bool warning;
    std::string file;
    int line;
    int column;
    std::string message;
  };

  bool ok = false;
  // Every file, each after the files it imports, as FileDescriptorSets: with source info, JSON
  // names and every option, and with the source-retention options stripped.
  std::string retained;
  std::string stripped;
  std::vector<Diagnostic> diagnostics;
};

namespace {

// A stream over a string it owns.
class StringStream final : public gp::io::ZeroCopyInputStream {
 public:
  explicit StringStream(std::string content)
      : content_(std::move(content)),
        stream_(content_.data(), static_cast<int>(content_.size())) {}

  bool Next(const void** data, int* size) override {
    return stream_.Next(data, size);
  }
  void BackUp(int count) override { stream_.BackUp(count); }
  bool Skip(int count) override { return stream_.Skip(count); }
  int64_t ByteCount() const override { return stream_.ByteCount(); }

 private:
  std::string content_;
  gp::io::ArrayInputStream stream_;
};

// The files the Rust side resolves, through its callback.
class CallbackSourceTree final : public SourceTree {
 public:
  CallbackSourceTree(libprotoc_shim_open_fn open, void* context)
      : open_(open), context_(context) {}

  gp::io::ZeroCopyInputStream* Open(absl::string_view filename) override {
    libprotoc_shim_slice content{nullptr, 0};
    int result =
        open_(context_, libprotoc_shim_slice{filename.data(), filename.size()},
              &content);
    std::string text = content.data == nullptr
                           ? std::string()
                           : std::string(content.data, content.len);
    if (result == 0) {
      if (text.size() > static_cast<size_t>(INT_MAX)) {
        last_error_ = "The file is too large.";
        return nullptr;
      }
      last_error_.clear();
      return new StringStream(std::move(text));
    }
    // SourceTree's own message for a missing file.
    last_error_ = result == 1 ? "File not found." : std::move(text);
    return nullptr;
  }

  std::string GetLastErrorMessage() override { return last_error_; }

 private:
  libprotoc_shim_open_fn open_;
  void* context_;
  std::string last_error_;
};

// Collects the errors and warnings of the parser, the descriptor pool and the checks after them.
class Diagnostics final : public MultiFileErrorCollector,
                          public gp::DescriptorPool::ErrorCollector {
 public:
  explicit Diagnostics(libprotoc_shim_compilation& compilation)
      : compilation_(compilation) {}

  void RecordError(absl::string_view filename, int line, int column,
                   absl::string_view message) override {
    Add(false, filename, line, column, message);
  }
  void RecordWarning(absl::string_view filename, int line, int column,
                     absl::string_view message) override {
    Add(true, filename, line, column, message);
  }
  void RecordError(absl::string_view filename, absl::string_view element_name,
                   const gp::Message* descriptor, ErrorLocation location,
                   absl::string_view message) override {
    Add(false, filename, -1, -1, message);
  }
  void RecordWarning(absl::string_view filename,
                     absl::string_view element_name,
                     const gp::Message* descriptor, ErrorLocation location,
                     absl::string_view message) override {
    Add(true, filename, -1, -1, message);
  }

  bool found_errors() const { return found_errors_; }

 private:
  void Add(bool warning, absl::string_view filename, int line, int column,
           absl::string_view message) {
    found_errors_ = found_errors_ || !warning;
    compilation_.diagnostics.push_back(libprotoc_shim_compilation::Diagnostic{
        warning, std::string(filename), line, column, std::string(message)});
  }

  libprotoc_shim_compilation& compilation_;
  bool found_errors_ = false;
};

// The edition of `file`, from its FileDescriptorProto: FileDescriptor::edition() is private.
gp::Edition EditionOf(const gp::FileDescriptor& file) {
  gp::FileDescriptorProto proto;
  file.CopyTo(&proto);
  if (proto.syntax() == "editions") return proto.edition();
  if (proto.syntax() == "proto3") return gp::Edition::EDITION_PROTO3;
  return gp::Edition::EDITION_PROTO2;
}

// ---------------------------------------------------------------------------------------------
// protoc's checks after parsing, from command_line_interface.cc.

bool HasReservedFieldNumber(const gp::FieldDescriptor* field) {
  if (field->number() >= gp::FieldDescriptor::kFirstReservedNumber &&
      field->number() <= gp::FieldDescriptor::kLastReservedNumber) {
    return true;
  }
  return false;
}

bool HasDebugRedactBehavior(const gp::EnumDescriptor& enm) {
  for (int i = 0; i < enm.value_count(); ++i) {
    const gp::EnumValueDescriptor* value = enm.value(i);
    if (value->options().debug_redact()) {
      return true;
    }
  }
  return false;
}

bool HasDebugRedactBehavior(
    const gp::Descriptor& desc,
    absl::flat_hash_map<const gp::Descriptor*, bool>& visited);

bool HasDebugRedactBehavior(
    const gp::FieldDescriptor& field,
    absl::flat_hash_map<const gp::Descriptor*, bool>& visited) {
  // We do not check field.options().debug_redact() here because that only
  // controls redaction of that specific field.  The problematic case is enum
  // values, which can turn *other* custom options into redaction markers.
  if (field.enum_type() != nullptr &&
      HasDebugRedactBehavior(*field.enum_type())) {
    return true;
  }
  if (field.message_type() != nullptr &&
      HasDebugRedactBehavior(*field.message_type(), visited)) {
    return true;
  }
  return false;
}

bool HasDebugRedactBehavior(
    const gp::Descriptor& desc,
    absl::flat_hash_map<const gp::Descriptor*, bool>& visited) {
  auto result = visited.emplace(&desc, false);
  if (!result.second) {
    return result.first->second;
  }
  for (int i = 0; i < desc.field_count(); ++i) {
    if (HasDebugRedactBehavior(*desc.field(i), visited)) {
      visited[&desc] = true;
      return true;
    }
  }
  return false;
}

// Look for any enums with values marked debug_redact within this message
// schema.  These can be used to mark fields that need to be redacted in debug
// string APIs, but are only discoverable via reflection that doesn't force
// linkage.
absl::optional<std::string> FindDebugRedactMarker(
    const gp::FileDescriptor& desc) {
  absl::optional<std::string> debug_redact_value;
  absl::flat_hash_map<const gp::Descriptor*, bool> visited;
  gp::internal::VisitDescriptors(
      desc, [&debug_redact_value, &visited](const gp::FieldDescriptor& field) {
        if (field.is_extension() && HasDebugRedactBehavior(field, visited)) {
          debug_redact_value = std::string(field.full_name());
        }
      });
  return debug_redact_value;
}

bool ValidateOptionImports(const gp::FileDescriptor& file,
                           const gp::DescriptorPool& pool,
                           gp::DescriptorPool::ErrorCollector* printer) {
  for (int i = 0; i < file.option_dependency_count(); ++i) {
    const gp::FileDescriptor* dep =
        pool.FindFileByName(file.option_dependency_name(i));
    if (dep == nullptr) {
      // If we don't have the dependency we can't validate it, assume it's ok.
      continue;
    }
    absl::optional<std::string> debug_redact_value =
        FindDebugRedactMarker(*dep);
    if (debug_redact_value.has_value()) {
      printer->RecordError(
          file.name(), "", nullptr,
          gp::DescriptorPool::ErrorCollector::OPTION_NAME,
          absl::StrCat(
              "Option dependency ", dep->name(), " contains a custom option ",
              *debug_redact_value,
              " marked debug_redact, which is used to mark fields that need to "
              "be redacted in debug string APIs. Switch to a regular import or "
              "remove the debug_redact annotation to avoid potentially leaking "
              "sensitive data."));
      return false;
    }
  }

  return true;
}

// Indicates whether the field is compatible with the given target type.
bool IsFieldCompatible(const gp::FieldDescriptor& field,
                       gp::FieldOptions::OptionTargetType target_type) {
  const gp::RepeatedField<int>& allowed_targets = field.options().targets();
  return allowed_targets.empty() ||
         absl::c_linear_search(allowed_targets, target_type);
}

// Converts the OptionTargetType enum to a string suitable for use in error
// messages.
absl::string_view TargetTypeString(
    gp::FieldOptions::OptionTargetType target_type) {
  switch (target_type) {
    case gp::FieldOptions::TARGET_TYPE_FILE:
      return "file";
    case gp::FieldOptions::TARGET_TYPE_EXTENSION_RANGE:
      return "extension range";
    case gp::FieldOptions::TARGET_TYPE_MESSAGE:
      return "message";
    case gp::FieldOptions::TARGET_TYPE_FIELD:
      return "field";
    case gp::FieldOptions::TARGET_TYPE_ONEOF:
      return "oneof";
    case gp::FieldOptions::TARGET_TYPE_ENUM:
      return "enum";
    case gp::FieldOptions::TARGET_TYPE_ENUM_ENTRY:
      return "enum entry";
    case gp::FieldOptions::TARGET_TYPE_SERVICE:
      return "service";
    case gp::FieldOptions::TARGET_TYPE_METHOD:
      return "method";
    default:
      return "unknown";
  }
}

// Recursively validates that the options message (or subpiece of an options
// message) is compatible with the given target type.
bool ValidateTargetConstraintsRecursive(
    const gp::Message& m, gp::DescriptorPool::ErrorCollector& error_collector,
    absl::string_view file_name,
    gp::FieldOptions::OptionTargetType target_type) {
  std::vector<const gp::FieldDescriptor*> fields;
  const gp::Reflection* reflection = m.GetReflection();
  reflection->ListFields(m, &fields);
  bool success = true;
  for (const auto* field : fields) {
    if (!IsFieldCompatible(*field, target_type)) {
      success = false;
      error_collector.RecordError(
          file_name, "", nullptr,
          gp::DescriptorPool::ErrorCollector::OPTION_NAME,
          absl::StrCat("Option ", field->full_name(),
                       " cannot be set on an entity of type `",
                       TargetTypeString(target_type), "`."));
    }
    if (field->type() == gp::FieldDescriptor::TYPE_MESSAGE) {
      if (field->is_repeated()) {
        int field_size = reflection->FieldSize(m, field);
        for (int i = 0; i < field_size; ++i) {
          if (!ValidateTargetConstraintsRecursive(
                  reflection->GetRepeatedMessage(m, field, i), error_collector,
                  file_name, target_type)) {
            success = false;
          }
        }
      } else if (!ValidateTargetConstraintsRecursive(
                     reflection->GetMessage(m, field), error_collector,
                     file_name, target_type)) {
        success = false;
      }
    }
  }
  return success;
}

// Validates that the options message is correct with respect to target
// constraints, returning true if successful. This function converts the
// options message to a DynamicMessage so that we have visibility into custom
// options.
bool ValidateTargetConstraints(
    const gp::Message& options, const gp::DescriptorPool& pool,
    gp::DescriptorPool::ErrorCollector& error_collector,
    absl::string_view file_name,
    gp::FieldOptions::OptionTargetType target_type) {
  const gp::Descriptor* descriptor =
      pool.FindMessageTypeByName(options.GetTypeName());
  if (descriptor == nullptr) {
    // We were unable to find the options message in the descriptor pool. This
    // implies that the proto files we are working with do not depend on
    // descriptor.proto, in which case there are no custom options to worry
    // about. We can therefore skip the use of DynamicMessage.
    return ValidateTargetConstraintsRecursive(options, error_collector,
                                              file_name, target_type);
  } else {
    gp::DynamicMessageFactory factory;
    std::unique_ptr<gp::Message> dynamic_message(
        factory.GetPrototype(descriptor)->New());
    std::string serialized;
    if (!options.SerializeToString(&serialized) ||
        !dynamic_message->ParseFromString(serialized)) {
      error_collector.RecordError(
          file_name, "", nullptr,
          gp::DescriptorPool::ErrorCollector::OPTION_VALUE,
          absl::StrCat("Failed to reparse the options ", options.GetTypeName(),
                       "."));
      return false;
    }
    return ValidateTargetConstraintsRecursive(*dynamic_message, error_collector,
                                              file_name, target_type);
  }
}

// The overloaded GetTargetType() functions below allow us to map from a
// descriptor type to the associated OptionTargetType enum.
gp::FieldOptions::OptionTargetType GetTargetType(const gp::FileDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_FILE;
}

gp::FieldOptions::OptionTargetType GetTargetType(
    const gp::Descriptor::ExtensionRange*) {
  return gp::FieldOptions::TARGET_TYPE_EXTENSION_RANGE;
}

gp::FieldOptions::OptionTargetType GetTargetType(const gp::Descriptor*) {
  return gp::FieldOptions::TARGET_TYPE_MESSAGE;
}

gp::FieldOptions::OptionTargetType GetTargetType(const gp::FieldDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_FIELD;
}

gp::FieldOptions::OptionTargetType GetTargetType(const gp::OneofDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_ONEOF;
}

gp::FieldOptions::OptionTargetType GetTargetType(const gp::EnumDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_ENUM;
}

gp::FieldOptions::OptionTargetType GetTargetType(
    const gp::EnumValueDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_ENUM_ENTRY;
}

gp::FieldOptions::OptionTargetType GetTargetType(
    const gp::ServiceDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_SERVICE;
}

gp::FieldOptions::OptionTargetType GetTargetType(const gp::MethodDescriptor*) {
  return gp::FieldOptions::TARGET_TYPE_METHOD;
}

// The checks protoc's CommandLineInterface::Run makes of the files it parsed, before it runs any
// generator: option imports, reserved field numbers, option targets, generic services, and the
// latest edition protoc supports.
bool Validate(const std::vector<const gp::FileDescriptor*>& parsed_files,
              const gp::DescriptorPool& pool, Diagnostics& diagnostics) {
  bool validation_error = false;  // Defer exiting so we log more warnings.

  for (const gp::FileDescriptor* file : parsed_files) {
    if (!ValidateOptionImports(*file, pool, &diagnostics)) {
      validation_error = true;
    }

    if (file->options().cc_generic_services() ||
        file->options().java_generic_services() ||
        file->options().py_generic_services()) {
      diagnostics.RecordWarning(
          file->name(), "options", nullptr,
          gp::DescriptorPool::ErrorCollector::OPTION_VALUE,
          "Generic services (cc_generic_services, java_generic_services, and "
          "py_generic_services) are deprecated in favor of using plugins that "
          "generate code specific to your particular RPC system. Additional "
          "code generator options may be required to enable generic services "
          "and total removal of these options is planned in future breaking "
          "releases.");
    }

    gp::internal::VisitDescriptors(
        *file, [&](const gp::FieldDescriptor& field) {
          if (HasReservedFieldNumber(&field)) {
            validation_error = true;
            std::string error;
            if (field.number() >= gp::FieldDescriptor::kFirstReservedNumber &&
                field.number() <= gp::FieldDescriptor::kLastReservedNumber) {
              error = absl::StrCat(
                  "Field numbers ", gp::FieldDescriptor::kFirstReservedNumber,
                  " through ", gp::FieldDescriptor::kLastReservedNumber,
                  " are reserved for the protocol buffer library "
                  "implementation.");
            } else {
              error = absl::StrCat("Field number ", field.number(),
                                   " is reserved for specific purposes.");
            }
            diagnostics.RecordError(
                field.file()->name(), field.full_name(), nullptr,
                gp::DescriptorPool::ErrorCollector::NUMBER, error);
          }
        });
  }

  // We visit one file at a time because we need to provide the file name for
  // error messages. Usually we can get the file name from any descriptor with
  // something like descriptor->file()->name(), but ExtensionRange does not
  // support this.
  for (const gp::FileDescriptor* file : parsed_files) {
    gp::FileDescriptorProto proto;
    file->CopyTo(&proto);
    gp::internal::VisitDescriptors(
        *file, proto, [&](const auto& descriptor, const auto& proto) {
          if (!ValidateTargetConstraints(proto.options(), pool, diagnostics,
                                         file->name(),
                                         GetTargetType(&descriptor))) {
            validation_error = true;
          }
        });
  }

  if (validation_error) {
    return false;
  }

  // CommandLineInterface::EnforceProtocEditionsSupport.
  for (const gp::FileDescriptor* file : parsed_files) {
    if (gp::compiler::CanSkipEditionCheck(file->name())) {
      continue;
    }
    gp::Edition edition = EditionOf(*file);
    if (edition > gp::compiler::ProtocMaximumEdition()) {
      diagnostics.RecordError(
          file->name(), "", nullptr,
          gp::DescriptorPool::ErrorCollector::OTHER,
          absl::StrCat("is a file using edition ", edition,
                       ", which is later than the protoc maximum supported "
                       "edition ",
                       gp::compiler::ProtocMaximumEdition(), "."));
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------------------------------

// Adds `file` after the files it imports, and those it imports for options, as protoc's
// CommandLineInterface::GetTransitiveDependencies orders them.
void AddTransitive(const gp::FileDescriptor* file,
                   absl::flat_hash_set<const gp::FileDescriptor*>& seen,
                   std::vector<const gp::FileDescriptor*>& order) {
  if (!seen.insert(file).second) return;
  for (int i = 0; i < file->dependency_count(); ++i) {
    AddTransitive(file->dependency(i), seen, order);
  }
  for (int i = 0; i < file->option_dependency_count(); ++i) {
    const gp::FileDescriptor* dep =
        file->pool()->FindFileByName(file->option_dependency_name(i));
    if (dep != nullptr) AddTransitive(dep, seen, order);
  }
  order.push_back(file);
}

// Encodes `set` as protoc encodes --descriptor_set_out: deterministically.
std::string Encode(const gp::FileDescriptorSet& set) {
  std::string out;
  {
    gp::io::StringOutputStream stream(&out);
    gp::io::CodedOutputStream coded(&stream);
    coded.SetSerializationDeterministic(true);
    set.SerializeToCodedStream(&coded);
  }
  return out;
}

void Compile(const std::vector<std::string>& inputs, SourceTree& tree,
             libprotoc_shim_compilation& compilation) {
  Diagnostics diagnostics(compilation);
  SourceTreeDescriptorDatabase database(&tree);
  database.RecordErrorsTo(&diagnostics);
  gp::DescriptorPool pool(&database, database.GetValidationErrorCollector());

  // As protoc's CommandLineInterface::Run sets up its pool.
  pool.EnforceWeakDependencies(true);
  pool.EnforceSymbolVisibility(true);
  pool.EnforceNamingStyle(true);
  pool.EnforceProtoLimits(true);
  pool.EnforceFeatureSupportValidation(true);
  // protoc's feature defaults with no built-in generator, as plugins get them.
  absl::StatusOr<gp::FeatureSetDefaults> defaults =
      gp::FeatureResolver::CompileDefaults(
          gp::FeatureSet::descriptor(), {},
          gp::compiler::ProtocMinimumEdition(),
          gp::compiler::MaximumKnownEdition());
  if (!defaults.ok()) {
    diagnostics.RecordError("", -1, -1, defaults.status().ToString());
    return;
  }
  absl::Status status = pool.SetFeatureSetDefaults(*std::move(defaults));
  if (!status.ok()) {
    diagnostics.RecordError("", -1, -1, status.ToString());
    return;
  }
  pool.EnforceExtensionDeclarations(
      gp::ExtDeclEnforcementLevel::kCustomExtensions);

  // Unused imports are reported in the files given, as protoc reports them in its inputs.
  for (const std::string& input : inputs) {
    pool.AddDirectInputFile(input);
  }
  std::vector<const gp::FileDescriptor*> parsed_files;
  bool parsed = true;
  for (const std::string& input : inputs) {
    const gp::FileDescriptor* file = pool.FindFileByName(input);
    if (file == nullptr) {
      parsed = false;
      break;
    }
    parsed_files.push_back(file);
  }
  pool.ClearDirectInputFiles();
  if (!parsed) {
    if (!diagnostics.found_errors()) {
      diagnostics.RecordError("", -1, -1, "Failed to compile the protos.");
    }
    return;
  }
  if (!Validate(parsed_files, pool, diagnostics)) {
    return;
  }

  absl::flat_hash_set<const gp::FileDescriptor*> seen;
  std::vector<const gp::FileDescriptor*> order;
  for (const gp::FileDescriptor* file : parsed_files) {
    AddTransitive(file, seen, order);
  }
  gp::FileDescriptorSet retained;
  gp::FileDescriptorSet stripped;
  for (const gp::FileDescriptor* file : order) {
    gp::FileDescriptorProto* proto = retained.add_file();
    file->CopyTo(proto);
    file->CopySourceCodeInfoTo(proto);
    file->CopyJsonNameTo(proto);
    gp::FileDescriptorProto* without = stripped.add_file();
    *without = *proto;
    gp::compiler::StripSourceRetentionOptions(*file->pool(), *without);
  }
  compilation.retained = Encode(retained);
  compilation.stripped = Encode(stripped);
  compilation.ok = !diagnostics.found_errors();
}

libprotoc_shim_slice Slice(const std::string& value) {
  return libprotoc_shim_slice{value.data(), value.size()};
}

}  // namespace

extern "C" {

// Compiles the files `inputs`, by import name, and every file they import, opening each with
// `open`. Null only when it can't be allocated; free it with libprotoc_shim_compilation_free.
libprotoc_shim_compilation* libprotoc_shim_compile(const libprotoc_shim_slice* inputs, size_t count,
                                     libprotoc_shim_open_fn open, void* context) {
  auto* compilation = new (std::nothrow) libprotoc_shim_compilation();
  if (compilation == nullptr) return nullptr;
  try {
    std::vector<std::string> names;
    names.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      names.emplace_back(inputs[i].data, inputs[i].len);
    }
    CallbackSourceTree tree(open, context);
    Compile(names, tree, *compilation);
  } catch (const std::exception& error) {
    compilation->ok = false;
    compilation->diagnostics.push_back(libprotoc_shim_compilation::Diagnostic{
        false, "", -1, -1, absl::StrCat("libprotoc failed: ", error.what())});
  } catch (...) {
    compilation->ok = false;
    compilation->diagnostics.push_back(libprotoc_shim_compilation::Diagnostic{
        false, "", -1, -1, "libprotoc failed"});
  }
  return compilation;
}

int libprotoc_shim_compilation_ok(const libprotoc_shim_compilation* compilation) {
  return compilation->ok ? 1 : 0;
}

libprotoc_shim_slice libprotoc_shim_compilation_retained(
    const libprotoc_shim_compilation* compilation) {
  return Slice(compilation->retained);
}

libprotoc_shim_slice libprotoc_shim_compilation_stripped(
    const libprotoc_shim_compilation* compilation) {
  return Slice(compilation->stripped);
}

size_t libprotoc_shim_compilation_diagnostic_count(
    const libprotoc_shim_compilation* compilation) {
  return compilation->diagnostics.size();
}

libprotoc_shim_diagnostic libprotoc_shim_compilation_diagnostic(
    const libprotoc_shim_compilation* compilation, size_t index) {
  const auto& diagnostic = compilation->diagnostics.at(index);
  return libprotoc_shim_diagnostic{diagnostic.warning ? 1 : 0, Slice(diagnostic.file),
                            diagnostic.line, diagnostic.column,
                            Slice(diagnostic.message)};
}

void libprotoc_shim_compilation_free(libprotoc_shim_compilation* compilation) {
  delete compilation;
}

// Whether protoc skips its editions checks for the file `name`, such as the well-known types.
int libprotoc_shim_can_skip_edition_check(libprotoc_shim_slice name) {
  return gp::compiler::CanSkipEditionCheck(absl::string_view(name.data, name.len))
             ? 1
             : 0;
}

// Writes the name of `edition` as protoc's messages give it, such as "2024", into `out`, which
// has room for `capacity` bytes, and returns its length.
size_t libprotoc_shim_edition_name(int edition, char* out, size_t capacity) {
  std::string name = absl::StrCat(static_cast<gp::Edition>(edition));
  size_t length = name.size() < capacity ? name.size() : capacity;
  name.copy(out, length);
  return length;
}

// libprotoc's version, as protoc gives generators its own: major * 1000000 + minor * 1000 + patch.
int libprotoc_shim_version(void) { return GOOGLE_PROTOBUF_VERSION; }

libprotoc_shim_slice libprotoc_shim_version_suffix(void) {
  return libprotoc_shim_slice{GOOGLE_PROTOBUF_VERSION_SUFFIX,
                       sizeof(GOOGLE_PROTOBUF_VERSION_SUFFIX) - 1};
}

}  // extern "C"
