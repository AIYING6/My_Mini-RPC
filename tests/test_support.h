#pragma once

// Legacy early-return check for tests that predate the shared assertion layer.
// Prefer MMRPC_TEST_EXPECT_* / MMRPC_TEST_CASE from mmrpc_test_assertions.h:
// they print expected vs. actual values and keep running after a failure.

#include "mmrpc_test_assertions.h"

#define MMRPC_CHECK(condition)                                     \
    do {                                                            \
        if (!(condition)) {                                         \
            std::cerr << "CHECK failed: " #condition << " at "     \
                      << __FILE__ << ':' << __LINE__ << '\n';      \
            return EXIT_FAILURE;                                    \
        }                                                           \
    } while (false)
