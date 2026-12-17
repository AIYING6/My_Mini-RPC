#include "mmrpc/rpc/rpc_codec.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>

namespace mmrpc::rpc {
namespace {

using mmrpc::base::Status;
using mmrpc::base::StatusCode;

[[nodiscard]] std::string describeVersion(std::uint8_t version) {
    return " (frame version=" + std::to_string(static_cast<unsigned>(version)) +
           ", supported=" + std::to_string(static_cast<unsigned>(kMinSupportedProtocolVersion)) +
           ".." + std::to_string(static_cast<unsigned>(kMaxSupportedProtocolVersion)) + ")";
}

[[nodiscard]] std::uint16_t readUint16BigEndian(const char* data) noexcept {
    const auto* bytes = reinterpret_cast<const unsigned char*>(data);
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[0]) << 8U) |
                                      static_cast<std::uint16_t>(bytes[1]));
}

[[nodiscard]] std::uint32_t readUint32BigEndian(const char* data) noexcept {
    const auto* bytes = reinterpret_cast<const unsigned char*>(data);
    return (static_cast<std::uint32_t>(bytes[0]) << 24U) |
           (static_cast<std::uint32_t>(bytes[1]) << 16U) |
           (static_cast<std::uint32_t>(bytes[2]) << 8U) |
           static_cast<std::uint32_t>(bytes[3]);
}

[[nodiscard]] std::uint64_t readUint64BigEndian(const char* data) noexcept {
    const auto* bytes = reinterpret_cast<const unsigned char*>(data);
    std::uint64_t value = 0;
    for (std::size_t index = 0; index < 8; ++index) {
        value = (value << 8U) | static_cast<std::uint64_t>(bytes[index]);
    }
    return value;
}

void appendUint16BigEndian(std::string* output, std::uint16_t value) {
    output->push_back(static_cast<char>((value >> 8U) & 0xFFU));
    output->push_back(static_cast<char>(value & 0xFFU));
}

void appendUint32BigEndian(std::string* output, std::uint32_t value) {
    output->push_back(static_cast<char>((value >> 24U) & 0xFFU));
    output->push_back(static_cast<char>((value >> 16U) & 0xFFU));
    output->push_back(static_cast<char>((value >> 8U) & 0xFFU));
    output->push_back(static_cast<char>(value & 0xFFU));
}

void appendUint64BigEndian(std::string* output, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        output->push_back(static_cast<char>((value >> static_cast<unsigned int>(shift)) & 0xFFU));
    }
}

[[nodiscard]] WireHeader parseWireHeader(const char* data) noexcept {
    WireHeader header;
    header.version = static_cast<std::uint8_t>(static_cast<unsigned char>(data[4]));
    header.frame_type =
        static_cast<FrameType>(static_cast<std::uint8_t>(static_cast<unsigned char>(data[5])));
    header.flags = readUint16BigEndian(data + 6);
    header.request_id = readUint64BigEndian(data + 8);
    header.metadata_length = readUint32BigEndian(data + 16);
    header.payload_length = readUint32BigEndian(data + 20);
    header.reserved = readUint64BigEndian(data + 24);
    return header;
}

[[nodiscard]] bool requiresRequestId(FrameType type) noexcept {
    return type == FrameType::kRequest || type == FrameType::kResponse ||
           type == FrameType::kCancel;
}

[[nodiscard]] Status validateRequestId(FrameType type, std::uint64_t request_id,
                                       StatusCode error_code) {
    if (requiresRequestId(type) && request_id == 0) {
        return Status(error_code, "REQUEST, RESPONSE, and CANCEL request_id must be non-zero");
    }
    if (!requiresRequestId(type) && request_id != 0) {
        return Status(error_code, "PING, PONG, and GOAWAY request_id must be zero");
    }
    return Status::okStatus();
}

}  // namespace

DecodeResult DecodeResult::needMoreData() { return DecodeResult{}; }

DecodeResult DecodeResult::frameReady(RpcFrame value) {
    DecodeResult result;
    result.state = DecodeState::kFrameReady;
    result.frame.emplace(std::move(value));
    return result;
}

RpcCodec::RpcCodec(CodecLimits limits) : limits_(limits) {
    if (limits_.max_buffered_bytes < kWireHeaderSize) {
        limits_.max_buffered_bytes = kWireHeaderSize;
    }
}

base::Result<std::string> RpcCodec::encode(const RpcFrame& frame) const {
    const Status validation = validateOutgoingFrame(frame);
    if (!validation.ok()) {
        return validation;
    }

    const auto metadata_length = static_cast<std::uint32_t>(frame.metadata.size());
    const auto payload_length = static_cast<std::uint32_t>(frame.payload.size());
    const std::size_t total_length = kWireHeaderSize + frame.metadata.size() + frame.payload.size();

    std::string output;
    output.reserve(total_length);
    output.append(kProtocolMagic.data(), kProtocolMagic.size());
    output.push_back(static_cast<char>(frame.version));
    output.push_back(static_cast<char>(frame.frame_type));
    appendUint16BigEndian(&output, frame.flags);
    appendUint64BigEndian(&output, frame.request_id);
    appendUint32BigEndian(&output, metadata_length);
    appendUint32BigEndian(&output, payload_length);
    appendUint64BigEndian(&output, 0);
    output.append(frame.metadata);
    output.append(frame.payload);
    return output;
}

base::Result<DecodeResult> RpcCodec::tryDecode(net::Buffer* input) const {
    if (input == nullptr) {
        return Status(StatusCode::kInvalidArgument, "RpcCodec::tryDecode received a null Buffer");
    }

    if (input->readableBytes() > limits_.max_buffered_bytes) {
        return Status(StatusCode::kResourceExhausted,
                      "Input Buffer exceeds max_buffered_bytes; close connection to prevent unbounded memory growth");
    }

    if (input->readableBytes() < kWireHeaderSize) {
        return DecodeResult::needMoreData();
    }

    const char* data = input->peek();
    if (!std::equal(kProtocolMagic.begin(), kProtocolMagic.end(), data)) {
        return Status(StatusCode::kProtocolError, "Invalid RPC frame magic");
    }

    const WireHeader header = parseWireHeader(data);
    const Status header_validation = validateIncomingHeader(header);
    if (!header_validation.ok()) {
        return header_validation;
    }

    const std::size_t metadata_length = static_cast<std::size_t>(header.metadata_length);
    const std::size_t payload_length = static_cast<std::size_t>(header.payload_length);

    if (metadata_length > limits_.max_metadata_length) {
        return Status(StatusCode::kResourceExhausted, "RPC metadata length exceeds configured limit");
    }
    if (payload_length > limits_.max_payload_length) {
        return Status(StatusCode::kResourceExhausted, "RPC payload length exceeds configured limit");
    }

    if (metadata_length > limits_.max_buffered_bytes - kWireHeaderSize) {
        return Status(StatusCode::kResourceExhausted, "RPC frame length exceeds input-buffer limit");
    }
    const std::size_t remaining_after_metadata =
        limits_.max_buffered_bytes - kWireHeaderSize - metadata_length;
    if (payload_length > remaining_after_metadata) {
        return Status(StatusCode::kResourceExhausted, "RPC frame length exceeds input-buffer limit");
    }

    const std::size_t total_length = kWireHeaderSize + metadata_length + payload_length;
    if (input->readableBytes() < total_length) {
        return DecodeResult::needMoreData();
    }

    RpcFrame frame;
    frame.version = header.version;
    frame.frame_type = header.frame_type;
    frame.flags = header.flags;
    frame.request_id = header.request_id;
    frame.metadata.assign(data + kWireHeaderSize, metadata_length);
    frame.payload.assign(data + kWireHeaderSize + metadata_length, payload_length);

    input->retrieve(total_length);
    return DecodeResult::frameReady(std::move(frame));
}

Status RpcCodec::validateOutgoingFrame(const RpcFrame& frame) const {
    if (!isSupportedProtocolVersion(frame.version)) {
        return Status(StatusCode::kInvalidArgument,
                      "Cannot encode frame with unsupported protocol version" +
                          describeVersion(frame.version));
    }
    if (!isKnownFrameType(static_cast<std::uint8_t>(frame.frame_type))) {
        return Status(StatusCode::kInvalidArgument, "Unknown RPC frame_type");
    }
    if ((frame.flags & static_cast<std::uint16_t>(~kSupportedFlagsMask)) != 0) {
        return Status(StatusCode::kInvalidArgument, "Current protocol version does not support non-zero flags");
    }

    const Status request_id_status =
        validateRequestId(frame.frame_type, frame.request_id, StatusCode::kInvalidArgument);
    if (!request_id_status.ok()) {
        return request_id_status;
    }

    if (frame.metadata.size() > limits_.max_metadata_length ||
        frame.metadata.size() > std::numeric_limits<std::uint32_t>::max()) {
        return Status(StatusCode::kResourceExhausted, "RPC metadata length exceeds encoding limit");
    }
    if (frame.payload.size() > limits_.max_payload_length ||
        frame.payload.size() > std::numeric_limits<std::uint32_t>::max()) {
        return Status(StatusCode::kResourceExhausted, "RPC payload length exceeds encoding limit");
    }

    const std::size_t total_length = kWireHeaderSize + frame.metadata.size() + frame.payload.size();
    if (total_length > limits_.max_buffered_bytes) {
        return Status(StatusCode::kResourceExhausted, "RPC frame length exceeds max_buffered_bytes");
    }
    return Status::okStatus();
}

Status RpcCodec::validateIncomingHeader(const WireHeader& header) const {
    if (!isSupportedProtocolVersion(header.version)) {
        return Status(StatusCode::kProtocolError,
                      "Unsupported RPC protocol version" + describeVersion(header.version));
    }
    if (!isKnownFrameType(static_cast<std::uint8_t>(header.frame_type))) {
        return Status(StatusCode::kProtocolError, "Unknown RPC frame_type");
    }
    if ((header.flags & static_cast<std::uint16_t>(~kSupportedFlagsMask)) != 0) {
        return Status(StatusCode::kProtocolError, "Unsupported flags for current protocol version");
    }
    if (header.reserved != 0) {
        return Status(StatusCode::kProtocolError, "reserved field must be zero");
    }
    return validateRequestId(header.frame_type, header.request_id, StatusCode::kProtocolError);
}

}  // namespace mmrpc::rpc
