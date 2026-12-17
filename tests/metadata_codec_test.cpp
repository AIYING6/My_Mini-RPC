#include <cstdlib>
#include <string>

#include "mmrpc/base/status.h"
#include "mmrpc/rpc/metadata_codec.h"
#include "test_support.h"

int main() {
    mmrpc::rpc::RequestMeta request;
    request.service = "S";
    request.method = "M";
    request.remaining_timeout_ms = 150;
    request.idempotent = true;
    request.caller = "C";

    auto encoded = mmrpc::rpc::MetadataCodec::encodeRequest(request);
    MMRPC_CHECK(encoded.ok());
    const std::string expected{
        static_cast<char>(0x0A), static_cast<char>(0x01), 'S',
        static_cast<char>(0x12), static_cast<char>(0x01), 'M',
        static_cast<char>(0x18), static_cast<char>(0x96), static_cast<char>(0x01),
        static_cast<char>(0x28), static_cast<char>(0x01),
        static_cast<char>(0x32), static_cast<char>(0x01), 'C'};
    MMRPC_CHECK(encoded.value() == expected);

    // 字段 7 是未来字段，当前解码器应该按 Protobuf 规则跳过。
    std::string with_unknown = encoded.value();
    with_unknown.append("\x3A\x03new", 5);
    auto decoded = mmrpc::rpc::MetadataCodec::decodeRequest(with_unknown);
    MMRPC_CHECK(decoded.ok());
    MMRPC_CHECK(decoded.value().service == "S");
    MMRPC_CHECK(decoded.value().method == "M");
    MMRPC_CHECK(decoded.value().remaining_timeout_ms == 150U);
    MMRPC_CHECK(decoded.value().idempotent);
    MMRPC_CHECK(decoded.value().caller == "C");

    mmrpc::rpc::ResponseMeta response;
    response.status_code = mmrpc::base::StatusCode::kUnavailable;
    response.error_message = "backend down";
    response.server_elapsed_us = 1234;
    auto response_bytes = mmrpc::rpc::MetadataCodec::encodeResponse(response);
    MMRPC_CHECK(response_bytes.ok());
    auto response_decoded = mmrpc::rpc::MetadataCodec::decodeResponse(response_bytes.value());
    MMRPC_CHECK(response_decoded.ok());
    MMRPC_CHECK(response_decoded.value().status_code ==
                 mmrpc::base::StatusCode::kUnavailable);
    MMRPC_CHECK(response_decoded.value().error_message == "backend down");
    MMRPC_CHECK(response_decoded.value().server_elapsed_us == 1234U);

    auto missing_method = mmrpc::rpc::MetadataCodec::decodeRequest("\x0A\x01S");
    MMRPC_CHECK(!missing_method.ok());
    MMRPC_CHECK(missing_method.status().code() == mmrpc::base::StatusCode::kProtocolError);

    const std::string truncated_bytes{
        static_cast<char>(0x0A), static_cast<char>(0x05), 'a', 'b', 'c'};
    auto truncated = mmrpc::rpc::MetadataCodec::decodeRequest(truncated_bytes);
    MMRPC_CHECK(!truncated.ok());
    return EXIT_SUCCESS;
}
