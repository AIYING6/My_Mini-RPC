#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace mmrpc::rpc {

/**
 * @brief 定义 My_Mini_RPC V1 的二进制帧格式和内存中的逻辑对象。
 *
 *   - 网络字节序
 *   - TCP 字节流
 *   - 定长头部与变长消息体
 *   - 半包与粘包
 *   - 协议版本和长度校验
 *
 * 重要边界：
 *   WireHeader 只是字段语义定义，不能直接 memcpy 到网络。
 *   编解码器必须逐字段按照大端字节序读写。
 *
 */

inline constexpr std::array<char, 4> kProtocolMagic{'N', 'B', 'R', 'P'};

// Protocol version negotiation.
//
// Every frame carries a one-byte version at offset 4. Both peers must agree on
// the version before any application frame is exchanged:
//   * A sender encodes with the highest version it supports and the peer is
//     known to accept (kCurrentProtocolVersion unless configured otherwise).
//   * A receiver accepts any version in [kMinSupportedProtocolVersion,
//     kMaxSupportedProtocolVersion] and treats anything else as a protocol
//     error, failing the connection instead of guessing at the format.
//   * Adding an optional frame type or an optional flag bumps nothing.
//     "Optional" does not mean "ignorable": a receiver that decodes a frame
//     type it does not understand closes the connection instead of silently
//     skipping the frame. If a future change needs old receivers to keep the
//     connection and skip the frame, that is a new flag bit and still not a
//     version bump. A change to the fixed header layout bumps
//     kCurrentProtocolVersion and the range above widens to keep old peers
//     readable during a rolling upgrade.
//
// See docs/PROTOCOL.md for the full compatibility policy.
inline constexpr std::uint8_t kMinSupportedProtocolVersion = 1;
inline constexpr std::uint8_t kMaxSupportedProtocolVersion = 1;
inline constexpr std::uint8_t kCurrentProtocolVersion = kMaxSupportedProtocolVersion;
inline constexpr std::size_t kWireHeaderSize = 32;

// Flags are version-gated: a flag is only legal if its bit is in the mask of the
// frame's version. V1 defines no flags, so the mask is zero and any non-zero
// flag is a protocol error.
inline constexpr std::uint16_t kSupportedFlagsMask = 0;

[[nodiscard]] constexpr bool isSupportedProtocolVersion(std::uint8_t version) noexcept {
    return version >= kMinSupportedProtocolVersion && version <= kMaxSupportedProtocolVersion;
}

enum class FrameType : std::uint8_t {
    kRequest = 1,
    kResponse = 2,
    kCancel = 3,
    kPing = 4,
    kPong = 5,
    kGoAway = 6,
};

[[nodiscard]] bool isKnownFrameType(std::uint8_t raw_type) noexcept;
[[nodiscard]] std::string_view frameTypeName(FrameType type) noexcept;

/**
 * @brief 解码后得到的逻辑头部。
 *
 * 该结构体没有 packed 属性，也不会被直接发送到网络。
 */
struct WireHeader {
    std::uint8_t version{kCurrentProtocolVersion};
    FrameType frame_type{FrameType::kRequest};
    std::uint16_t flags{0};
    std::uint64_t request_id{0};
    std::uint32_t metadata_length{0};
    std::uint32_t payload_length{0};
    std::uint64_t reserved{0};
};

/**
 * @brief 一条完整 RPC 帧。
 *
 * The frame layer intentionally treats metadata as opaque bytes. MetadataCodec
 * interprets those bytes using the protobuf-compatible schema generated from
 * proto/rpc_metadata.proto, keeping framing independent from message semantics.
 */
struct RpcFrame {
    std::uint8_t version{kCurrentProtocolVersion};
    FrameType frame_type{FrameType::kRequest};
    std::uint16_t flags{0};
    std::uint64_t request_id{0};
    std::string metadata;
    std::string payload;
};

/**
 * @brief 编解码安全限制。
 *
 * 默认值对应冻结方案：Metadata 64 KiB、Payload 16 MiB、输入缓冲 32 MiB。
 */
struct CodecLimits {
    std::size_t max_metadata_length{64U * 1024U};
    std::size_t max_payload_length{16U * 1024U * 1024U};
    std::size_t max_buffered_bytes{32U * 1024U * 1024U};
};

}  // namespace mmrpc::rpc
