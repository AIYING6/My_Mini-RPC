#include "mmrpc/rpc/admin_server.h"

#include <exception>
#include <latch>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "mmrpc/net/buffer.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/net/tcp_connection.h"
#include "mmrpc/net/tcp_server.h"

namespace mmrpc::rpc {

namespace {

struct AdminConnectionState {
    bool responded{false};
};

const char* reasonPhrase(int status_code) {
    switch (status_code) {
        case 200:
            return "OK";
        case 400:
            return "Bad Request";
        case 404:
            return "Not Found";
        case 405:
            return "Method Not Allowed";
        case 431:
            return "Request Header Fields Too Large";
        case 500:
            return "Internal Server Error";
        case 503:
            return "Service Unavailable";
        default:
            return "OK";
    }
}

}  // namespace

AdminServer::AdminServer(Handler handler, std::string bind_address, std::uint16_t port,
                         std::string name)
    : handler_(std::move(handler)),
      bind_address_(std::move(bind_address)),
      port_(port),
      name_(std::move(name)) {}

AdminServer::~AdminServer() { stop(); }

void AdminServer::start() {
    if (thread_) {
        return;
    }
    thread_ = std::make_unique<net::EventLoopThread>(
        net::EventLoopThread::ThreadInitCallback{}, name_ + "-loop");
    loop_ = thread_->startLoop();

    std::latch ready{1};
    std::exception_ptr failure;
    loop_->runInLoop([this, &ready, &failure] {
        try {
            server_ = std::make_unique<net::TcpServer>(
                loop_, net::InetAddress(bind_address_, port_), name_);
            // 所有管理连接都在同一个 loop 线程上处理：handler 读取的指标因此可以
            // 在 stop() 时按同线程顺序安全销毁，不需要额外的跨线程等待。
            server_->setThreadCount(0);
            server_->setConnectionCallback([this](const net::TcpConnectionPtr& connection) {
                onConnection(connection);
            });
            server_->setMessageCallback(
                [this](const net::TcpConnectionPtr& connection, net::Buffer* input,
                       net::Timestamp) { onMessage(connection, input); });
            server_->start();
        } catch (...) {
            failure = std::current_exception();
        }
        ready.count_down();
    });
    ready.wait();

    if (failure) {
        stop();
        std::rethrow_exception(failure);
    }
}

void AdminServer::stop() {
    if (!thread_) {
        return;
    }
    if (loop_ != nullptr) {
        auto to_destroy = std::move(server_);
        std::latch destroyed{1};
        loop_->queueInLoop([&to_destroy, &destroyed] {
            to_destroy.reset();
            destroyed.count_down();
        });
        destroyed.wait();
    }
    server_.reset();
    thread_.reset();
    loop_ = nullptr;
}

void AdminServer::onConnection(const net::TcpConnectionPtr& connection) {
    if (connection->connected()) {
        connection->setContext(std::make_shared<AdminConnectionState>());
    }
}

void AdminServer::onMessage(const net::TcpConnectionPtr& connection, net::Buffer* input) {
    auto state = connection->context<AdminConnectionState>();
    if (!state) {
        state = std::make_shared<AdminConnectionState>();
        connection->setContext(state);
    }
    if (state->responded) {
        return;
    }

    const std::string_view data(input->peek(), input->readableBytes());
    const auto header_end = data.find("\r\n\r\n");
    if (header_end == std::string_view::npos) {
        if (data.size() > kMaxHeaderBytes) {
            state->responded = true;
            connection->send(
                encodeResponse({431, "text/plain; charset=utf-8", "request headers too large\n"}));
            connection->shutdown();
        }
        return;
    }
    state->responded = true;

    const auto line_end = data.find("\r\n");
    const std::string_view request_line =
        data.substr(0, line_end == std::string_view::npos ? data.size() : line_end);
    const auto first_space = request_line.find(' ');
    const auto second_space =
        first_space == std::string_view::npos ? std::string_view::npos
                                              : request_line.find(' ', first_space + 1U);
    if (first_space == std::string_view::npos || first_space == 0U ||
        second_space == std::string_view::npos || second_space == first_space + 1U) {
        connection->send(encodeResponse({400, "text/plain; charset=utf-8", "bad request\n"}));
        connection->shutdown();
        return;
    }

    HttpRequest request;
    request.method = std::string(request_line.substr(0, first_space));
    request.target =
        std::string(request_line.substr(first_space + 1U, second_space - first_space - 1U));
    const auto query = request.target.find('?');
    request.path = request.target.substr(0, query);

    HttpResponse response;
    try {
        response = handler_(request);
    } catch (const std::exception& error) {
        response = {500, "text/plain; charset=utf-8",
                    std::string("internal error: ") + error.what() + "\n"};
    } catch (...) {
        response = {500, "text/plain; charset=utf-8", "internal error\n"};
    }
    connection->send(encodeResponse(response));
    // Half-close after the response is flushed so the client observes EOF as the
    // end of the body (we never keep-alive a diagnostic connection).
    connection->shutdown();
}

std::string AdminServer::encodeResponse(const HttpResponse& response) {
    std::string encoded;
    encoded.reserve(128U + response.body.size());
    encoded += "HTTP/1.1 ";
    encoded += std::to_string(response.status_code);
    encoded += ' ';
    encoded += reasonPhrase(response.status_code);
    encoded += "\r\nContent-Type: ";
    encoded += response.content_type;
    encoded += "\r\nContent-Length: ";
    encoded += std::to_string(response.body.size());
    encoded += "\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n";
    encoded += response.body;
    return encoded;
}

}  // namespace mmrpc::rpc
