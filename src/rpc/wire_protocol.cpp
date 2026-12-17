#include "mmrpc/rpc/wire_protocol.h"

namespace mmrpc::rpc {

bool isKnownFrameType(std::uint8_t raw_type) noexcept {
    switch (static_cast<FrameType>(raw_type)) {
        case FrameType::kRequest:
        case FrameType::kResponse:
        case FrameType::kCancel:
        case FrameType::kPing:
        case FrameType::kPong:
        case FrameType::kGoAway:
            return true;
    }
    return false;
}

std::string_view frameTypeName(FrameType type) noexcept {
    switch (type) {
        case FrameType::kRequest:
            return "REQUEST";
        case FrameType::kResponse:
            return "RESPONSE";
        case FrameType::kCancel:
            return "CANCEL";
        case FrameType::kPing:
            return "PING";
        case FrameType::kPong:
            return "PONG";
        case FrameType::kGoAway:
            return "GOAWAY";
    }
    return "UNKNOWN";
}

}  // namespace mmrpc::rpc
