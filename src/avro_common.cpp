#include "avro_common.hpp"

#include <cctype>

namespace duckdb {

namespace avro {

std::string StringLower(const std::string &str) {
	std::string result(str);
	for (auto &c : result) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return result;
}

bool StringEqualsCaseInsensitive(const std::string &a, const std::string &b) {
	return StringLower(a) == StringLower(b);
}

cxx::LogicalType CreateNullType(cxx::Context &context) {
	return context.GetFactory().ParseType("\"NULL\"");
}

AvroFileBuffer AvroFileBuffer::Read(const cxx::Context &context, const std::string &path) {
	return Read(context, path, cxx::FileMetadata::Create());
}

AvroFileBuffer AvroFileBuffer::Read(const cxx::Context &context, const std::string &path,
                                    const cxx::FileMetadata &metadata) {
	auto fs = context.GetFileSystem();
	auto handle = fs.OpenFile(path, {cxx::FileFlags::READ, cxx::FileFlags::EXTERNAL_FILE_CACHE}, metadata.AsView());

	AvroFileBuffer result;
	result.size = handle.Size();
	result.data = std::unique_ptr<char[]>(new char[result.size ? result.size : 1]);
	//! a read at an offset only comes up short at the end of the file
	if (result.size && handle.ReadAt(result.data.get(), result.size, 0) != result.size) {
		throw InvalidInputError("Avro file \"" + path + "\" ended before its reported size");
	}
	return result;
}

} // namespace avro

} // namespace duckdb
