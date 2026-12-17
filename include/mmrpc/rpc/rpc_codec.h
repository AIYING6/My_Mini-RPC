#pragma once

#include <optional>
#include <string>

#include "mmrpc/base/result.h"
#include "mmrpc/net/buffer.h"
#include "mmrpc/rpc/wire_protocol.h"

namespace mmrpc::rpc {

/**
 * @brief 将 RpcFrame 编码成网络字节，并从 TCP 输入 Buffer 中增量解码完整帧。
 *
 *   - TCP 没有消息边界
 *   - 半包、粘包
 *   - 大端字节序
 *   - 长度字段校验
 *   - 有界内存与恶意输入防护
 *
 * 线程要求：
 *   RpcCodec 自身不保存每连接解析状态，只保存只读限制，可在不同连接中复用。
 *   但传入的 Buffer 仍应只在其所属 EventLoop 线程中访问。
 *
 */

enum class DecodeState {
    kNeedMoreData,
    kFrameReady,
};

struct DecodeResult {
    DecodeState state{DecodeState::kNeedMoreData};
    std::optional<RpcFrame> frame;

    [[nodiscard]] static DecodeResult needMoreData();
    [[nodiscard]] static DecodeResult frameReady(RpcFrame value);
};

class RpcCodec {
  public:
    explicit RpcCodec(CodecLimits limits = {});

    /**
     * @brief 将一条逻辑帧编码为 32 字节头部 + metadata + payload。
     */
    [[nodiscard]] base::Result<std::string> encode(const RpcFrame& frame) const;

    /**
     * @brief 尝试从输入 Buffer 中解析一条完整帧。
     *
     * 返回 kNeedMoreData 时不会消费 Buffer；返回 kFrameReady 时只消费一条帧；
     * 返回错误时也不会消费 Buffer，连接层可以记录错误后关闭连接。
     */
    [[nodiscard]] base::Result<DecodeResult> tryDecode(net::Buffer* input) const;

    [[nodiscard]] const CodecLimits& limits() const noexcept { return limits_; }

  private:
    [[nodiscard]] base::Status validateOutgoingFrame(const RpcFrame& frame) const;
    [[nodiscard]] base::Status validateIncomingHeader(const WireHeader& header) const;

    CodecLimits limits_;
};

}  // namespace mmrpc::rpc
