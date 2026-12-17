#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace mmrpc::net {

/**
 * @brief 网络输入和输出缓冲区。
 *
 * readable 区保存尚未处理的数据，writable 区保存可继续写入的空间。
 */
class Buffer {
  public:
    static constexpr std::size_t kCheapPrepend = 8;
    static constexpr std::size_t kInitialSize = 1024;

    explicit Buffer(std::size_t initial_size = kInitialSize)
        : storage_(kCheapPrepend + initial_size),
          reader_index_(kCheapPrepend),
          writer_index_(kCheapPrepend) {}

    [[nodiscard]] std::size_t readableBytes() const noexcept {
        return writer_index_ - reader_index_;
    }
    [[nodiscard]] std::size_t writableBytes() const noexcept {
        return storage_.size() - writer_index_;
    }
    [[nodiscard]] std::size_t prependableBytes() const noexcept { return reader_index_; }
    [[nodiscard]] const char* peek() const noexcept { return begin() + reader_index_; }
    [[nodiscard]] char* beginWrite() noexcept { return begin() + writer_index_; }
    [[nodiscard]] const char* beginWrite() const noexcept { return begin() + writer_index_; }

    void retrieve(std::size_t length);
    void retrieveUntil(const char* end);
    void retrieveAll() noexcept;
    [[nodiscard]] std::string retrieveAsString(std::size_t length);
    [[nodiscard]] std::string retrieveAllAsString();

    void append(std::string_view data) { append(data.data(), data.size()); }
    void append(const char* data, std::size_t length);
    void ensureWritableBytes(std::size_t length);
    void hasWritten(std::size_t length);
    void unwrite(std::size_t length);
    void prepend(const void* data, std::size_t length);
    void shrink(std::size_t reserve);

    [[nodiscard]] ssize_t readFd(int fd, int* saved_errno);
    [[nodiscard]] ssize_t writeFd(int fd, int* saved_errno);

  private:
    [[nodiscard]] char* begin() noexcept { return storage_.data(); }
    [[nodiscard]] const char* begin() const noexcept { return storage_.data(); }
    void makeSpace(std::size_t length);

    std::vector<char> storage_;
    std::size_t reader_index_;
    std::size_t writer_index_;
};

}  // namespace mmrpc::net
