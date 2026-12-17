#pragma once

// Shared assertion layer for all My_Mini_RPC unit tests.
//
// Design goals:
//   * Zero external dependency (no doctest/gtest download), header-only.
//   * Print expected vs. actual values instead of only the expression text.
//   * Keep running after a failed check so one run exposes as many problems as
//     possible; the test binary still exits non-zero through MMRPC_TEST_MAIN.
//   * Provide a TEST_CASE registry so a multi-scenario file reads as a list of
//     named cases rather than one long main().

#include <cstdlib>
#include <exception>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace mmrpc::test {

struct Registry {
    struct Entry {
        const char* name;
        std::function<bool()> body;
    };
    std::vector<Entry> cases;
    std::size_t failed_checks{0};
    std::size_t passed_checks{0};
    bool abort_current{false};
};

// Inline variable => one instance per binary even if the header is included
// from several translation units.
inline Registry& registry() {
    static Registry instance;
    return instance;
}

inline void record_failure(const char* file, int line, std::string_view what) {
    ++registry().failed_checks;
    std::cerr << "  [FAIL] " << file << ':' << line << "  " << what << '\n';
}

inline void record_success() { ++registry().passed_checks; }

// Fallback for types without operator<<: print "<unprintable>".
template <class T, class = void>
struct IsStreamable : std::false_type {};
template <class T>
struct IsStreamable<T, std::void_t<decltype(std::declval<std::ostream&>()
                                                << std::declval<const T&>())>>
    : std::true_type {};

template <class T>
std::string stringify(const T& value) {
    if constexpr (IsStreamable<T>::value) {
        std::ostringstream out;
        out << value;
        return out.str();
    } else {
        return "<unprintable>";
    }
}

inline std::string stringify(std::string_view value) {
    return '"' + std::string(value) + '"';
}
inline std::string stringify(const char* value) {
    return value ? '"' + std::string(value) + '"' : "nullptr";
}
inline std::string stringify(bool value) { return value ? "true" : "false"; }

}  // namespace mmrpc::test

// ---------------------------------------------------------------------------
// Public macros
// ---------------------------------------------------------------------------

// Equality with value printing: MMRPC_TEST_EXPECT_EQ(a.StatusCode(), StatusCode::kOk)
#define MMRPC_TEST_EXPECT_EQ(actual, expected)                                              \
    do {                                                                                   \
        const auto& mmrpc_actual_ = (actual);                                          \
        const auto& mmrpc_expected_ = (expected);                                      \
        if (mmrpc_actual_ == mmrpc_expected_) {                                    \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            std::ostringstream mmrpc_what_;                                            \
            mmrpc_what_ << "EXPECT_EQ failed\n"                                        \
                            << "    expected: "                                            \
                            << ::mmrpc::test::stringify(mmrpc_expected_) << '\n'   \
                            << "    actual:   "                                            \
                            << ::mmrpc::test::stringify(mmrpc_actual_) << '\n'     \
                            << "    expr:     " #actual " == " #expected;                  \
            ::mmrpc::test::record_failure(__FILE__, __LINE__, mmrpc_what_.str());  \
        }                                                                                  \
    } while (false)

#define MMRPC_TEST_EXPECT_NE(actual, unexpected)                                            \
    do {                                                                                   \
        const auto& mmrpc_actual_ = (actual);                                          \
        const auto& mmrpc_unexpected_ = (unexpected);                                  \
        if (!(mmrpc_actual_ == mmrpc_unexpected_)) {                               \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            std::ostringstream mmrpc_what_;                                            \
            mmrpc_what_ << "EXPECT_NE failed\n"                                        \
                            << "    both are: "                                            \
                            << ::mmrpc::test::stringify(mmrpc_actual_) << '\n'     \
                            << "    expr:      " #actual " != " #unexpected;               \
            ::mmrpc::test::record_failure(__FILE__, __LINE__, mmrpc_what_.str());  \
        }                                                                                  \
    } while (false)

#define MMRPC_TEST_EXPECT_TRUE(expr)                                                       \
    do {                                                                                   \
        if ((expr)) {                                                                      \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            ::mmrpc::test::record_failure(__FILE__, __LINE__,                          \
                                             "EXPECT_TRUE failed: " #expr);               \
        }                                                                                  \
    } while (false)

#define MMRPC_TEST_EXPECT_FALSE(expr)                                                      \
    do {                                                                                   \
        if (!(expr)) {                                                                     \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            ::mmrpc::test::record_failure(__FILE__, __LINE__,                          \
                                             "EXPECT_FALSE failed: " #expr);              \
        }                                                                                  \
    } while (false)

#define MMRPC_TEST_EXPECT_LT(a, b)                                                         \
    do {                                                                                   \
        const auto& mmrpc_a_ = (a);                                                   \
        const auto& mmrpc_b_ = (b);                                                   \
        if (mmrpc_a_ < mmrpc_b_) {                                                 \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            std::ostringstream mmrpc_what_;                                            \
            mmrpc_what_ << "EXPECT_LT failed\n"                                        \
                            << "    expected: " #a " < " #b "\n"                           \
                            << "    actual:   "                                            \
                            << ::mmrpc::test::stringify(mmrpc_a_) << " vs "        \
                            << ::mmrpc::test::stringify(mmrpc_b_);                 \
            ::mmrpc::test::record_failure(__FILE__, __LINE__, mmrpc_what_.str());  \
        }                                                                                  \
    } while (false)

#define MMRPC_TEST_EXPECT_THROW(expr, ExceptionType)                                       \
    do {                                                                                   \
        bool mmrpc_threw_ = false;                                                     \
        try {                                                                              \
            (void)(expr);                                                                  \
        } catch (const ExceptionType&) {                                                   \
            mmrpc_threw_ = true;                                                       \
        } catch (...) {                                                                    \
            ::mmrpc::test::record_failure(                                             \
                __FILE__, __LINE__,                                                        \
                "EXPECT_THROW failed: " #expr " threw a different exception type");        \
            break;                                                                         \
        }                                                                                  \
        if (mmrpc_threw_) {                                                            \
            ::mmrpc::test::record_success();                                           \
        } else {                                                                           \
            ::mmrpc::test::record_failure(                                             \
                __FILE__, __LINE__, "EXPECT_THROW failed: " #expr " did not throw");       \
        }                                                                                  \
    } while (false)

// Register a named case. Usage:
//   MMRPC_TEST_CASE("deadline produces DEADLINE_EXCEEDED") { ... }
// Three-level indirection: __LINE__ is expanded when it flows through the
// middle macro, *before* the innermost macro pastes it into an identifier.
// With only two levels GCC keeps `line` as the literal token __LINE__ inside
// the ## operand, so every case collides on mmrpc_case___LINE__.
#define MMRPC_TEST_CASE_IMPL(name, line)                                               \
    static void mmrpc_case_##line();                                                   \
    static const bool mmrpc_registered_##line =                                        \
        (::mmrpc::test::registry().cases.push_back(                                    \
             {name, [] { mmrpc_case_##line(); return true; }}),                        \
         true);                                                                            \
    static void mmrpc_case_##line()

#define MMRPC_TEST_CASE_I(name, line) MMRPC_TEST_CASE_IMPL(name, line)
#define MMRPC_TEST_CASE(name) MMRPC_TEST_CASE_I(name, __LINE__)

// Define main() for a test binary built from TEST_CASE registrations.
#define MMRPC_TEST_MAIN()                                                              \
    int main() {                                                                           \
        std::size_t failed_cases = 0;                                                      \
        for (const auto& entry : ::mmrpc::test::registry().cases) {                    \
            const auto before = ::mmrpc::test::registry().failed_checks;               \
            std::cout << "[ RUN      ] " << entry.name << '\n';                            \
            try {                                                                          \
                entry.body();                                                              \
            } catch (const std::exception& error) {                                        \
                ++::mmrpc::test::registry().failed_checks;                             \
                std::cerr << "  [EXCEPTION] " << error.what() << '\n';                     \
            } catch (...) {                                                                \
                ++::mmrpc::test::registry().failed_checks;                             \
                std::cerr << "  [EXCEPTION] unknown exception\n";                           \
            }                                                                              \
            if (::mmrpc::test::registry().failed_checks != before) {                   \
                ++failed_cases;                                                            \
                std::cout << "[     FAIL ] " << entry.name << '\n';                        \
            } else {                                                                       \
                std::cout << "[       OK ] " << entry.name << '\n';                        \
            }                                                                              \
        }                                                                                  \
        const auto& reg = ::mmrpc::test::registry();                                   \
        std::cout << (reg.cases.size() - failed_cases) << '/' << reg.cases.size()           \
                  << " cases passed, " << reg.passed_checks << " checks passed, "           \
                  << reg.failed_checks << " failed\n";                                     \
        return (failed_cases == 0 && reg.failed_checks == 0) ? EXIT_SUCCESS : EXIT_FAILURE; \
    }
