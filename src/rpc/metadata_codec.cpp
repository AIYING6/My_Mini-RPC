#include "mmrpc/rpc/metadata_codec.h"

#include "mmrpc/rpc/rpc_metadata_schema.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

namespace mmrpc::rpc {
namespace {

constexpr std::uint8_t kWireVarint = 0;
constexpr std::uint8_t kWireFixed64 = 1;
constexpr std::uint8_t kWireLengthDelimited = 2;
constexpr std::uint8_t kWireFixed32 = 5;

void appendVarint(std::uint64_t value, std::string* output) {
    while (value >= 0x80U) {
        output->push_back(static_cast<char>((value & 0x7FU) | 0x80U));
        value >>= 7U;
    }
    output->push_back(static_cast<char>(value));
}

void appendKey(std::uint32_t field_number, std::uint8_t wire_type, std::string* output) {
    appendVarint((static_cast<std::uint64_t>(field_number) << 3U) | wire_type, output);
}

void appendString(std::uint32_t field_number, std::string_view value, std::string* output) {
    if (value.empty()) {
        return;
    }
    appendKey(field_number, kWireLengthDelimited, output);
    appendVarint(value.size(), output);
    output->append(value.data(), value.size());
}

void appendUInt(std::uint32_t field_number, std::uint64_t value, std::string* output) {
    if (value == 0U) {
        return;
    }
    appendKey(field_number, kWireVarint, output);
    appendVarint(value, output);
}

base::Result<std::uint64_t> readVarint(std::string_view input, std::size_t* position) {
    std::uint64_t value = 0;
    for (unsigned shift = 0; shift < 64U; shift += 7U) {
        if (*position >= input.size()) {
            return base::Status(base::StatusCode::kProtocolError,
                                "Protobuf varint is truncated");
        }
        const auto byte = static_cast<std::uint8_t>(input[*position]);
        ++(*position);
        if (shift == 63U && (byte & 0xFEU) != 0U) {
            return base::Status(base::StatusCode::kProtocolError,
                                "Protobuf varint exceeds 64-bit range");
        }
        value |= static_cast<std::uint64_t>(byte & 0x7FU) << shift;
        if ((byte & 0x80U) == 0U) {
            return value;
        }
    }
    return base::Status(base::StatusCode::kProtocolError, "Invalid protobuf varint");
}

base::Result<std::string_view> readLengthDelimited(std::string_view input,
                                                   std::size_t* position) {
    auto length_result = readVarint(input, position);
    if (!length_result.ok()) {
        return length_result.status();
    }
    const std::uint64_t length = length_result.value();
    if (length > input.size() - *position) {
        return base::Status(base::StatusCode::kProtocolError,
                            "Protobuf length field exceeds remaining bytes");
    }
    const auto safe_length = static_cast<std::size_t>(length);
    const std::string_view result = input.substr(*position, safe_length);
    *position += safe_length;
    return result;
}

base::Status skipField(std::uint8_t wire_type, std::string_view input, std::size_t* position) {
    switch (wire_type) {
        case kWireVarint: {
            auto value = readVarint(input, position);
            return value.ok() ? base::Status::okStatus() : value.status();
        }
        case kWireFixed64:
            if (input.size() - *position < 8U) {
                return {base::StatusCode::kProtocolError, "Truncated fixed64 field"};
            }
            *position += 8U;
            return base::Status::okStatus();
        case kWireLengthDelimited: {
            auto value = readLengthDelimited(input, position);
            return value.ok() ? base::Status::okStatus() : value.status();
        }
        case kWireFixed32:
            if (input.size() - *position < 4U) {
                return {base::StatusCode::kProtocolError, "Truncated fixed32 field"};
            }
            *position += 4U;
            return base::Status::okStatus();
        default:
            return {base::StatusCode::kProtocolError,
                    "Unsupported protobuf wire type: " + std::to_string(wire_type)};
    }
}

base::Result<std::pair<std::uint32_t, std::uint8_t>> readKey(std::string_view input,
                                                             std::size_t* position) {
    auto key_result = readVarint(input, position);
    if (!key_result.ok()) {
        return key_result.status();
    }
    const std::uint64_t key = key_result.value();
    const auto field_number = static_cast<std::uint32_t>(key >> 3U);
    const auto wire_type = static_cast<std::uint8_t>(key & 0x07U);
    if (field_number == 0U) {
        return base::Status(base::StatusCode::kProtocolError,
                            "Protobuf field number must be non-zero");
    }
    return std::pair{field_number, wire_type};
}

base::Status requireWireType(std::uint8_t actual, std::uint8_t expected,
                             std::uint32_t field_number) {
    if (actual == expected) {
        return base::Status::okStatus();
    }
    return {base::StatusCode::kProtocolError,
            "Field " + std::to_string(field_number) + " has mismatched wire type"};
}

base::Status validateStatusCode(std::uint64_t raw_code) {
    const auto maximum = static_cast<std::uint64_t>(base::StatusCode::kProtocolError);
    if (raw_code > maximum) {
        return {base::StatusCode::kProtocolError,
                "Response metadata contains unknown status code: " + std::to_string(raw_code)};
    }
    return base::Status::okStatus();
}

}  // namespace

base::Result<std::string> MetadataCodec::encodeRequest(const RequestMeta& metadata) {
    if (metadata.service.empty()) {
        return base::Status(base::StatusCode::kInvalidArgument, "service must not be empty");
    }
    if (metadata.method.empty()) {
        return base::Status(base::StatusCode::kInvalidArgument, "method must not be empty");
    }

    std::string output;
    output.reserve(metadata.service.size() + metadata.method.size() + metadata.trace_id.size() +
                   metadata.caller.size() + 24U);
    appendString(schema::request_meta::kService, metadata.service, &output);
    appendString(schema::request_meta::kMethod, metadata.method, &output);
    appendUInt(schema::request_meta::kRemainingTimeoutMs, metadata.remaining_timeout_ms, &output);
    appendString(schema::request_meta::kTraceId, metadata.trace_id, &output);
    appendUInt(schema::request_meta::kIdempotent, metadata.idempotent ? 1U : 0U, &output);
    appendString(schema::request_meta::kCaller, metadata.caller, &output);
    return output;
}

base::Result<RequestMeta> MetadataCodec::decodeRequest(std::string_view bytes) {
    RequestMeta metadata;
    std::size_t position = 0;
    while (position < bytes.size()) {
        auto key_result = readKey(bytes, &position);
        if (!key_result.ok()) {
            return key_result.status();
        }
        const auto [field_number, wire_type] = key_result.value();
        switch (field_number) {
            case schema::request_meta::kService:
            case schema::request_meta::kMethod:
            case schema::request_meta::kTraceId:
            case schema::request_meta::kCaller: {
                auto type_status = requireWireType(wire_type, kWireLengthDelimited, field_number);
                if (!type_status.ok()) {
                    return type_status;
                }
                auto value = readLengthDelimited(bytes, &position);
                if (!value.ok()) {
                    return value.status();
                }
                if (field_number == schema::request_meta::kService) {
                    metadata.service.assign(value.value());
                } else if (field_number == schema::request_meta::kMethod) {
                    metadata.method.assign(value.value());
                } else if (field_number == schema::request_meta::kTraceId) {
                    metadata.trace_id.assign(value.value());
                } else {
                    metadata.caller.assign(value.value());
                }
                break;
            }
            case schema::request_meta::kRemainingTimeoutMs:
            case schema::request_meta::kIdempotent: {
                auto type_status = requireWireType(wire_type, kWireVarint, field_number);
                if (!type_status.ok()) {
                    return type_status;
                }
                auto value = readVarint(bytes, &position);
                if (!value.ok()) {
                    return value.status();
                }
                if (field_number == schema::request_meta::kRemainingTimeoutMs) {
                    if (value.value() > std::numeric_limits<std::uint32_t>::max()) {
                        return base::Status(base::StatusCode::kProtocolError,
                                            "remaining_timeout_ms exceeds uint32 range");
                    }
                    metadata.remaining_timeout_ms = static_cast<std::uint32_t>(value.value());
                } else {
                    metadata.idempotent = value.value() != 0U;
                }
                break;
            }
            default: {
                const auto skip_status = skipField(wire_type, bytes, &position);
                if (!skip_status.ok()) {
                    return skip_status;
                }
                break;
            }
        }
    }

    if (metadata.service.empty() || metadata.method.empty()) {
        return base::Status(base::StatusCode::kProtocolError,
                            "Request metadata is missing service or method");
    }
    return metadata;
}

base::Result<std::string> MetadataCodec::encodeResponse(const ResponseMeta& metadata) {
    std::string output;
    output.reserve(metadata.error_message.size() + 24U);
    appendUInt(schema::response_meta::kStatusCode,
               static_cast<std::uint64_t>(metadata.status_code), &output);
    appendString(schema::response_meta::kErrorMessage, metadata.error_message, &output);
    appendUInt(schema::response_meta::kServerElapsedUs, metadata.server_elapsed_us, &output);
    return output;
}

base::Result<ResponseMeta> MetadataCodec::decodeResponse(std::string_view bytes) {
    ResponseMeta metadata;
    std::size_t position = 0;
    while (position < bytes.size()) {
        auto key_result = readKey(bytes, &position);
        if (!key_result.ok()) {
            return key_result.status();
        }
        const auto [field_number, wire_type] = key_result.value();
        if (field_number == schema::response_meta::kStatusCode ||
            field_number == schema::response_meta::kServerElapsedUs) {
            auto type_status = requireWireType(wire_type, kWireVarint, field_number);
            if (!type_status.ok()) {
                return type_status;
            }
            auto value = readVarint(bytes, &position);
            if (!value.ok()) {
                return value.status();
            }
            if (field_number == schema::response_meta::kStatusCode) {
                const auto code_status = validateStatusCode(value.value());
                if (!code_status.ok()) {
                    return code_status;
                }
                metadata.status_code = static_cast<base::StatusCode>(value.value());
            } else {
                metadata.server_elapsed_us = value.value();
            }
        } else if (field_number == schema::response_meta::kErrorMessage) {
            auto type_status = requireWireType(wire_type, kWireLengthDelimited, field_number);
            if (!type_status.ok()) {
                return type_status;
            }
            auto value = readLengthDelimited(bytes, &position);
            if (!value.ok()) {
                return value.status();
            }
            metadata.error_message.assign(value.value());
        } else {
            const auto skip_status = skipField(wire_type, bytes, &position);
            if (!skip_status.ok()) {
                return skip_status;
            }
        }
    }
    return metadata;
}

}  // namespace mmrpc::rpc
