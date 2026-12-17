#include <cstdlib>
#include <string>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "test_support.h"

int main() {
    using mmrpc::base::Result;
    using mmrpc::base::Status;
    using mmrpc::base::StatusCode;

    const Status ok;
    MMRPC_CHECK(ok.ok());
    MMRPC_CHECK(ok.toString() == "OK");

    const Status invalid(StatusCode::kInvalidArgument, "bad port");
    MMRPC_CHECK(!invalid.ok());
    MMRPC_CHECK(invalid.toString() == "INVALID_ARGUMENT: bad port");

    Result<int> value_result(42);
    MMRPC_CHECK(value_result.ok());
    MMRPC_CHECK(value_result.value() == 42);

    Result<int> error_result(Status(StatusCode::kUnavailable, "service unavailable"));
    MMRPC_CHECK(!error_result.ok());
    MMRPC_CHECK(error_result.status().code() == StatusCode::kUnavailable);

    return EXIT_SUCCESS;
}
