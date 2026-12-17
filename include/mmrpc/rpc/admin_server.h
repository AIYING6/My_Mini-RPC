#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"

namespace mmrpc::net {
class Buffer;
class EventLoop;
class EventLoopThread;
class TcpServer;
}  // namespace mmrpc::net

namespace mmrpc::rpc {

struct HttpRequest {
    std::string method;
    std::string target;
    // target without the query string (e.g. "/metrics" for "/metrics?x=1").
    std::string path;
};

struct HttpResponse {
    int status_code{200};
    std::string content_type{"text/plain; charset=utf-8"};
    std::string body;
};

/**
 * @brief 只读诊断用最小 HTTP/1.1 服务（GET only, Connection: close），给 RpcServer 的
 *   管理端口用：暴露 /metrics（Prometheus 文本）、/readyz（就绪探针）和 /status。
 *
 * 边界（有意不做通用 HTTP 服务）：
 *   - 只解析请求行（METHOD SP TARGET SP VERSION），请求头读到 CRLFCRLF 即丢弃，
 *     不解释 header（无 keep-alive / chunked / form / 路由框架）；
 *   - 每个 TCP 连接只回答一个请求并半关闭；请求超过 16 KiB 直接 431；
 *   - 跑在独立的 EventLoop 线程和独立端口上，不占用 RPC 端口，也不受
 *     RpcServer::stopAccepting()/drain() 影响（排空期间 /readyz 仍可返回 503）。
 */
class AdminServer final : private base::NonCopyable {
  public:
    using Handler = std::function<HttpResponse(const HttpRequest&)>;

    AdminServer(Handler handler, std::string bind_address, std::uint16_t port,
                std::string name = "mmrpc-admin");
    ~AdminServer();

    // Starts the internal EventLoop thread and listening socket. Throws
    // std::runtime_error if the port cannot be bound.
    void start();
    // Stops accepting/answering and joins the internal loop thread; idempotent.
    void stop();

  private:
    static constexpr std::size_t kMaxHeaderBytes = 16U * 1024U;

    void onConnection(const mmrpc::net::TcpConnectionPtr& connection);
    void onMessage(const mmrpc::net::TcpConnectionPtr& connection, mmrpc::net::Buffer* input);
    static std::string encodeResponse(const HttpResponse& response);

    Handler handler_;
    std::string bind_address_;
    std::uint16_t port_;
    std::string name_;
    std::unique_ptr<mmrpc::net::EventLoopThread> thread_;
    std::unique_ptr<mmrpc::net::TcpServer> server_;
    mmrpc::net::EventLoop* loop_{nullptr};
};

}  // namespace mmrpc::rpc
