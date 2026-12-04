import Citadel
import NIO
import XCTest

final class HandshakeFailureCloseTests: XCTestCase {
    /// A server that accepts the TCP connection but never sends the SSH banner makes the client hit
    /// its login timeout. The client must close the socket instead of leaving it open.
    func testLoginTimeoutClosesChannel() async throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        let acceptedChannel = group.any().makePromise(of: Channel.self)
        let server = try await ServerBootstrap(group: group)
            .serverChannelOption(ChannelOptions.socketOption(.so_reuseaddr), value: 1)
            .childChannelInitializer { channel in
                acceptedChannel.succeed(channel)
                return channel.eventLoop.makeSucceededVoidFuture()
            }
            .bind(host: "127.0.0.1", port: 0)
            .get()

        let settings = SSHClientSettings(
            host: "127.0.0.1",
            port: server.localAddress!.port!,
            authenticationMethod: { .passwordBased(username: "user", password: "password") },
            hostKeyValidator: .acceptAnything()
        )
        do {
            _ = try await SSHClient.connect(to: settings)
            XCTFail("Connecting to a silent server must fail")
        } catch ChannelError.connectTimeout {
        } catch {
            XCTFail("Expected ChannelError.connectTimeout, got \(error)")
        }

        let failedAt = NIODeadline.now()
        let serverSideChannel = try await acceptedChannel.futureResult.get()
        // Fallback so the test cannot hang when the client leaves the socket open.
        serverSideChannel.eventLoop.scheduleTask(in: .seconds(5)) {
            serverSideChannel.close(promise: nil)
        }
        try? await serverSideChannel.closeFuture.get()
        let closedAfter = NIODeadline.now() - failedAt
        XCTAssertLessThan(closedAfter, .seconds(2), "The client socket must be closed shortly after the login timeout")

        try await server.close()
        try await group.shutdownGracefully()
    }
}
