#include "mmrpc/json/value.h"

#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <utility>

#include "mmrpc/base/status.h"

namespace mmrpc::json {
namespace {

using mmrpc::base::Status;
using mmrpc::base::StatusCode;

class Parser final {
  public:
    explicit Parser(std::string_view input) : input_(input) {}

    Value parseRoot() {
        skipWhitespace();
        Value result = parseValue();
        skipWhitespace();
        if (!atEnd()) {
            fail("Trailing characters after JSON root value");
        }
        return result;
    }

  private:
    [[nodiscard]] bool atEnd() const noexcept { return position_ >= input_.size(); }

    [[nodiscard]] char peek() const {
        if (atEnd()) {
            fail("Unexpected end of JSON input");
        }
        return input_[position_];
    }

    char take() {
        const char ch = peek();
        ++position_;
        return ch;
    }

    [[noreturn]] void fail(const std::string& message) const {
        throw std::invalid_argument("JSON offset " + std::to_string(position_) + ": " +
                                    message);
    }

    void skipWhitespace() {
        while (!atEnd()) {
            const char ch = input_[position_];
            if (ch != ' ' && ch != '\t' && ch != '\r' && ch != '\n') {
                break;
            }
            ++position_;
        }
    }

    bool consume(std::string_view literal) {
        if (input_.substr(position_, literal.size()) != literal) {
            return false;
        }
        position_ += literal.size();
        return true;
    }

    void expect(char expected) {
        if (take() != expected) {
            fail(std::string("Expected character '") + expected + "'");
        }
    }

    Value parseValue() {
        skipWhitespace();
        switch (peek()) {
            case '{': return Value(parseObject());
            case '[': return Value(parseArray());
            case '"': return Value(parseString());
            case 't':
                if (!consume("true")) {
                    fail("Invalid true literal");
                }
                return Value(true);
            case 'f':
                if (!consume("false")) {
                    fail("Invalid false literal");
                }
                return Value(false);
            case 'n':
                if (!consume("null")) {
                    fail("Invalid null literal");
                }
                return Value(nullptr);
            default:
                if (peek() == '-' || (peek() >= '0' && peek() <= '9')) {
                    return Value(parseNumber());
                }
                fail("Unrecognized JSON value");
        }
    }

    Value::Object parseObject() {
        expect('{');
        skipWhitespace();
        Value::Object object;
        if (!atEnd() && peek() == '}') {
            ++position_;
            return object;
        }

        while (true) {
            skipWhitespace();
            if (peek() != '"') {
                fail("JSON object field name must be a string");
            }
            std::string key = parseString();
            skipWhitespace();
            expect(':');
            skipWhitespace();
            auto [iterator, inserted] = object.emplace(std::move(key), parseValue());
            if (!inserted) {
                fail("JSON object contains duplicate field: " + iterator->first);
            }
            skipWhitespace();
            const char delimiter = take();
            if (delimiter == '}') {
                break;
            }
            if (delimiter != ',') {
                fail("JSON object members must be separated by commas");
            }
        }
        return object;
    }

    Value::Array parseArray() {
        expect('[');
        skipWhitespace();
        Value::Array array;
        if (!atEnd() && peek() == ']') {
            ++position_;
            return array;
        }

        while (true) {
            array.push_back(parseValue());
            skipWhitespace();
            const char delimiter = take();
            if (delimiter == ']') {
                break;
            }
            if (delimiter != ',') {
                fail("JSON array elements must be separated by commas");
            }
            skipWhitespace();
        }
        return array;
    }

    static std::uint32_t hexDigit(char ch) {
        if (ch >= '0' && ch <= '9') {
            return static_cast<std::uint32_t>(ch - '0');
        }
        if (ch >= 'a' && ch <= 'f') {
            return static_cast<std::uint32_t>(ch - 'a' + 10);
        }
        if (ch >= 'A' && ch <= 'F') {
            return static_cast<std::uint32_t>(ch - 'A' + 10);
        }
        throw std::invalid_argument("Invalid hexadecimal character");
    }

    std::uint32_t parseUnicodeEscape() {
        if (position_ + 4U > input_.size()) {
            fail("Truncated Unicode escape");
        }
        std::uint32_t value = 0;
        try {
            for (int index = 0; index < 4; ++index) {
                value = (value << 4U) | hexDigit(input_[position_++]);
            }
        } catch (const std::invalid_argument&) {
            fail("Invalid Unicode escape");
        }
        return value;
    }

    static void appendUtf8(std::string& output, std::uint32_t code_point) {
        if (code_point <= 0x7FU) {
            output.push_back(static_cast<char>(code_point));
        } else if (code_point <= 0x7FFU) {
            output.push_back(static_cast<char>(0xC0U | (code_point >> 6U)));
            output.push_back(static_cast<char>(0x80U | (code_point & 0x3FU)));
        } else if (code_point <= 0xFFFFU) {
            output.push_back(static_cast<char>(0xE0U | (code_point >> 12U)));
            output.push_back(static_cast<char>(0x80U | ((code_point >> 6U) & 0x3FU)));
            output.push_back(static_cast<char>(0x80U | (code_point & 0x3FU)));
        } else if (code_point <= 0x10FFFFU) {
            output.push_back(static_cast<char>(0xF0U | (code_point >> 18U)));
            output.push_back(static_cast<char>(0x80U | ((code_point >> 12U) & 0x3FU)));
            output.push_back(static_cast<char>(0x80U | ((code_point >> 6U) & 0x3FU)));
            output.push_back(static_cast<char>(0x80U | (code_point & 0x3FU)));
        } else {
            throw std::invalid_argument("Unicode code point is out of range");
        }
    }

    std::string parseString() {
        expect('"');
        std::string output;
        while (!atEnd()) {
            const char ch = take();
            if (ch == '"') {
                return output;
            }
            if (static_cast<unsigned char>(ch) < 0x20U) {
                fail("JSON string contains an unescaped control character");
            }
            if (ch != '\\') {
                output.push_back(ch);
                continue;
            }
            if (atEnd()) {
                fail("Truncated JSON string escape");
            }
            switch (take()) {
                case '"': output.push_back('"'); break;
                case '\\': output.push_back('\\'); break;
                case '/': output.push_back('/'); break;
                case 'b': output.push_back('\b'); break;
                case 'f': output.push_back('\f'); break;
                case 'n': output.push_back('\n'); break;
                case 'r': output.push_back('\r'); break;
                case 't': output.push_back('\t'); break;
                case 'u': {
                    std::uint32_t code_point = parseUnicodeEscape();
                    if (code_point >= 0xD800U && code_point <= 0xDBFFU) {
                        if (position_ + 2U > input_.size() || input_[position_] != '\\' ||
                            input_[position_ + 1U] != 'u') {
                            fail("High surrogate is not followed by a low surrogate");
                        }
                        position_ += 2U;
                        const std::uint32_t low = parseUnicodeEscape();
                        if (low < 0xDC00U || low > 0xDFFFU) {
                            fail("Invalid low surrogate");
                        }
                        code_point = 0x10000U + ((code_point - 0xD800U) << 10U) +
                                     (low - 0xDC00U);
                    } else if (code_point >= 0xDC00U && code_point <= 0xDFFFU) {
                        fail("Isolated low surrogate");
                    }
                    appendUtf8(output, code_point);
                    break;
                }
                default: fail("Unknown JSON string escape");
            }
        }
        fail("JSON string is missing a closing quote");
    }

    double parseNumber() {
        const std::size_t start = position_;
        if (peek() == '-') {
            ++position_;
        }
        if (atEnd()) {
            fail("Truncated JSON number");
        }
        if (peek() == '0') {
            ++position_;
        } else {
            if (peek() < '1' || peek() > '9') {
                fail("Invalid JSON number");
            }
            while (!atEnd() && peek() >= '0' && peek() <= '9') {
                ++position_;
            }
        }
        if (!atEnd() && peek() == '.') {
            ++position_;
            if (atEnd() || peek() < '0' || peek() > '9') {
                fail("JSON fraction must contain digits");
            }
            while (!atEnd() && peek() >= '0' && peek() <= '9') {
                ++position_;
            }
        }
        if (!atEnd() && (peek() == 'e' || peek() == 'E')) {
            ++position_;
            if (!atEnd() && (peek() == '+' || peek() == '-')) {
                ++position_;
            }
            if (atEnd() || peek() < '0' || peek() > '9') {
                fail("JSON exponent is missing digits");
            }
            while (!atEnd() && peek() >= '0' && peek() <= '9') {
                ++position_;
            }
        }

        const std::string token(input_.substr(start, position_ - start));
        char* end = nullptr;
        const double value = std::strtod(token.c_str(), &end);
        if (end == nullptr || *end != '\0' || !std::isfinite(value)) {
            fail("JSON number is out of range");
        }
        return value;
    }

    std::string_view input_;
    std::size_t position_{0};
};

void appendStringified(const Value& value, std::string& output) {
    if (value.isNull()) {
        output += "null";
        return;
    }
    if (value.isBool()) {
        output += value.asBool() ? "true" : "false";
        return;
    }
    if (value.isNumber()) {
        const double number = value.asNumber();
        if (std::floor(number) == number &&
            number >= static_cast<double>(std::numeric_limits<std::int64_t>::min()) &&
            number <= static_cast<double>(std::numeric_limits<std::int64_t>::max())) {
            output += std::to_string(static_cast<std::int64_t>(number));
        } else {
            std::ostringstream stream;
            stream << std::setprecision(15) << number;
            output += stream.str();
        }
        return;
    }
    if (value.isString()) {
        output.push_back('"');
        output += escapeString(value.asString());
        output.push_back('"');
        return;
    }
    if (value.isArray()) {
        output.push_back('[');
        bool first = true;
        for (const Value& item : value.asArray()) {
            if (!first) {
                output.push_back(',');
            }
            first = false;
            appendStringified(item, output);
        }
        output.push_back(']');
        return;
    }

    output.push_back('{');
    bool first = true;
    for (const auto& [key, item] : value.asObject()) {
        if (!first) {
            output.push_back(',');
        }
        first = false;
        output.push_back('"');
        output += escapeString(key);
        output += "\":";
        appendStringified(item, output);
    }
    output.push_back('}');
}

}  // namespace

bool Value::isNull() const noexcept { return std::holds_alternative<std::nullptr_t>(storage_); }
bool Value::isBool() const noexcept { return std::holds_alternative<bool>(storage_); }
bool Value::isNumber() const noexcept { return std::holds_alternative<double>(storage_); }
bool Value::isString() const noexcept { return std::holds_alternative<std::string>(storage_); }
bool Value::isArray() const noexcept { return std::holds_alternative<Array>(storage_); }
bool Value::isObject() const noexcept { return std::holds_alternative<Object>(storage_); }

bool Value::asBool() const { return std::get<bool>(storage_); }
double Value::asNumber() const { return std::get<double>(storage_); }
const std::string& Value::asString() const { return std::get<std::string>(storage_); }
const Value::Array& Value::asArray() const { return std::get<Array>(storage_); }
const Value::Object& Value::asObject() const { return std::get<Object>(storage_); }
Value::Array& Value::asArray() { return std::get<Array>(storage_); }
Value::Object& Value::asObject() { return std::get<Object>(storage_); }

const Value* Value::find(std::string_view key) const noexcept {
    if (!isObject()) {
        return nullptr;
    }
    const auto iterator = asObject().find(key);
    return iterator == asObject().end() ? nullptr : &iterator->second;
}

Value* Value::find(std::string_view key) noexcept {
    if (!isObject()) {
        return nullptr;
    }
    const auto iterator = asObject().find(key);
    return iterator == asObject().end() ? nullptr : &iterator->second;
}

mmrpc::base::Result<Value> parse(std::string_view text) {
    try {
        return Parser(text).parseRoot();
    } catch (const std::exception& error) {
        return Status(StatusCode::kInvalidArgument, error.what());
    }
}

std::string escapeString(std::string_view text) {
    std::string output;
    output.reserve(text.size());
    constexpr char kHex[] = "0123456789abcdef";
    for (const char raw_ch : text) {
        const auto ch = static_cast<unsigned char>(raw_ch);
        switch (ch) {
            case '"': output += "\\\""; break;
            case '\\': output += "\\\\"; break;
            case '\b': output += "\\b"; break;
            case '\f': output += "\\f"; break;
            case '\n': output += "\\n"; break;
            case '\r': output += "\\r"; break;
            case '\t': output += "\\t"; break;
            default:
                if (ch < 0x20U) {
                    output += "\\u00";
                    output.push_back(kHex[(ch >> 4U) & 0x0FU]);
                    output.push_back(kHex[ch & 0x0FU]);
                } else {
                    output.push_back(static_cast<char>(ch));
                }
        }
    }
    return output;
}

std::string stringify(const Value& value) {
    std::string output;
    appendStringified(value, output);
    return output;
}

}  // namespace mmrpc::json
