#include <cstdlib>
#include <string>

#include "mmrpc/base/status.h"
#include "mmrpc/rpc/rpc_service_registry.h"
#include "test_support.h"

int main() {
    mmrpc::rpc::RpcServiceRegistry registry;
    auto status = registry.registerMethod(
        "Demo", "Echo",
        [](std::string_view payload, const mmrpc::rpc::RpcRequestContext& context)
            -> mmrpc::base::Result<std::string> {
            return std::to_string(context.request_id) + ":" + std::string(payload);
        });
    MMRPC_CHECK(status.ok());
    MMRPC_CHECK(registry.contains("Demo", "Echo"));
    MMRPC_CHECK(registry.methodCount() == 1U);

    auto duplicate = registry.registerMethod(
        "Demo", "Echo",
        [](std::string_view, const mmrpc::rpc::RpcRequestContext&)
            -> mmrpc::base::Result<std::string> { return std::string("duplicate"); });
    MMRPC_CHECK(!duplicate.ok());

    mmrpc::rpc::RpcRequestContext context;
    context.request_id = 9;
    auto response = registry.invoke("Demo", "Echo", "hello", context);
    MMRPC_CHECK(response.ok());
    MMRPC_CHECK(response.value() == "9:hello");

    auto missing = registry.invoke("Demo", "Missing", "", context);
    MMRPC_CHECK(!missing.ok());
    MMRPC_CHECK(missing.status().code() == mmrpc::base::StatusCode::kNotFound);

    auto exception_status = registry.registerMethod(
        "Demo", "Throw",
        [](std::string_view, const mmrpc::rpc::RpcRequestContext&)
            -> mmrpc::base::Result<std::string> { throw std::runtime_error("boom"); });
    MMRPC_CHECK(exception_status.ok());
    auto exception_result = registry.invoke("Demo", "Throw", "", context);
    MMRPC_CHECK(!exception_result.ok());
    MMRPC_CHECK(exception_result.status().code() == mmrpc::base::StatusCode::kInternal);
    return EXIT_SUCCESS;
}
