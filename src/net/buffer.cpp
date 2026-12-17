#include "mmrpc/net/buffer.h"

#include <sys/uio.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "mmrpc/net/socket.h"

namespace mmrpc::net {

void Buffer::retrieve(std::size_t length) {
    if (length < readableBytes()) {
        reader_index_ += length;
    } else {
        retrieveAll();
    }
}

void Buffer::retrieveUntil(const char* end) {
    assert(peek() <= end);
    assert(end <= beginWrite());
    retrieve(static_cast<std::size_t>(end - peek()));
}

void Buffer::retrieveAll() noexcept {
    reader_index_ = kCheapPrepend;
    writer_index_ = kCheapPrepend;
}

std::string Buffer::retrieveAsString(std::size_t length) {
    const std::size_t actual_length = std::min(length, readableBytes());
    std::string result(peek(), actual_length);
    retrieve(actual_length);
    return result;
}

std::string Buffer::retrieveAllAsString() { return retrieveAsString(readableBytes()); }

void Buffer::append(const char* data, std::size_t length) {
    ensureWritableBytes(length);
    std::copy(data, data + length, beginWrite());
    hasWritten(length);
}

void Buffer::ensureWritableBytes(std::size_t length) {
    if (writableBytes() < length) {
        makeSpace(length);
    }
    assert(writableBytes() >= length);
}

void Buffer::hasWritten(std::size_t length) {
    assert(length <= writableBytes());
    writer_index_ += length;
}

void Buffer::unwrite(std::size_t length) {
    assert(length <= readableBytes());
    writer_index_ -= length;
}

void Buffer::prepend(const void* data, std::size_t length) {
    assert(length <= prependableBytes());
    reader_index_ -= length;
    const auto* bytes = static_cast<const char*>(data);
    std::copy(bytes, bytes + length, begin() + reader_index_);
}

void Buffer::shrink(std::size_t reserve) {
    Buffer other;
    other.ensureWritableBytes(readableBytes() + reserve);
    other.append(peek(), readableBytes());
    storage_.swap(other.storage_);
    std::swap(reader_index_, other.reader_index_);
    std::swap(writer_index_, other.writer_index_);
}

ssize_t Buffer::readFd(int fd, int* saved_errno) {
    char extra_buffer[65536];
    iovec vectors[2];
    const std::size_t writable = writableBytes();

    vectors[0].iov_base = beginWrite();
    vectors[0].iov_len = writable;
    vectors[1].iov_base = extra_buffer;
    vectors[1].iov_len = sizeof(extra_buffer);

    const int vector_count = writable < sizeof(extra_buffer) ? 2 : 1;
    const ssize_t bytes_read = ::readv(fd, vectors, vector_count);
    if (bytes_read < 0) {
        if (saved_errno != nullptr) {
            *saved_errno = errno;
        }
        return bytes_read;
    }

    const auto count = static_cast<std::size_t>(bytes_read);
    if (count <= writable) {
        writer_index_ += count;
    } else {
        writer_index_ = storage_.size();
        append(extra_buffer, count - writable);
    }
    return bytes_read;
}

ssize_t Buffer::writeFd(int fd, int* saved_errno) {
    // A peer that resets the connection must surface as EPIPE, not kill the process.
    const ssize_t bytes_written = sendNoSigPipe(fd, peek(), readableBytes());
    if (bytes_written < 0 && saved_errno != nullptr) {
        *saved_errno = errno;
    }
    return bytes_written;
}

void Buffer::makeSpace(std::size_t length) {
    if (writableBytes() + prependableBytes() < length + kCheapPrepend) {
        storage_.resize(writer_index_ + length);
        return;
    }

    const std::size_t readable = readableBytes();
    std::copy(begin() + reader_index_, begin() + writer_index_, begin() + kCheapPrepend);
    reader_index_ = kCheapPrepend;
    writer_index_ = reader_index_ + readable;
}

}  // namespace mmrpc::net
