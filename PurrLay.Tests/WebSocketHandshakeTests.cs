using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Xunit;

namespace PurrLay.Tests;

public sealed class WebSocketHandshakeTests
{
    /// <summary>
    /// Every connection is handshaken on its own thread. They once shared one SHA1 instance, which is not
    /// thread-safe: players connecting at the same moment got a wrong Sec-WebSocket-Accept (often the hash of
    /// nothing, 2jmj7l5rSw0yVb/vlWAYkK/YBwk=) and their browser refused the relay.
    /// </summary>
    [Fact]
    public async Task PlayersConnectingAtTheSameMomentAllCompleteTheHandshake()
    {
        using var reservation = new TcpListener(IPAddress.Loopback, 0);
        reservation.Start();
        var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
        reservation.Stop();
        var originalServer = HTTPRestAPI.webServer;
        var connectionsBefore = Transport.GetTransportConnectionCount();
        using var server = new WebSockets(port);
        HTTPRestAPI.webServer = server;
        var sockets = new List<ClientWebSocket>();
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var failures = new List<string>();
            for (var round = 0; round < 5; round++)
            {
                var batch = Enumerable.Range(0, 48).Select(_ => new ClientWebSocket()).ToList();
                sockets.AddRange(batch);
                var attempts = batch.Select(async socket =>
                {
                    try { await socket.ConnectAsync(new Uri($"ws://127.0.0.1:{port}/"), timeout.Token); }
                    catch (WebSocketException e) { lock (failures) failures.Add(e.Message); }
                });
                await Task.WhenAll(attempts);
            }

            Assert.True(failures.Count == 0,
                $"{failures.Count} of {sockets.Count} handshakes failed, e.g. {failures.FirstOrDefault()}");
        }
        finally
        {
            foreach (var socket in sockets)
            {
                socket.Abort();
                socket.Dispose();
            }
            // Let the server see every disconnect before it is disposed: disposed first, it dropped the events still
            // queued, and up to ~55 of these connections stayed counted for the rest of the test process, failing the
            // deployment tests (which need an empty relay to retire) whenever they ran after this one.
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (Transport.GetTransportConnectionCount() > connectionsBefore && DateTime.UtcNow < deadline)
                await Task.Delay(20);
            server.Dispose();
            HTTPRestAPI.webServer = originalServer;
        }
    }

    /// <summary>
    /// A TCP connection that never sends its handshake held a thread forever (no receive timeout), so a few
    /// thousand idle sockets could exhaust the relay. The handshake now has `WS_HANDSHAKE_TIMEOUT_MS`.
    /// </summary>
    [Fact]
    public async Task AConnectionThatNeverSendsItsHandshakeIsClosed()
    {
        using var reservation = new TcpListener(IPAddress.Loopback, 0);
        reservation.Start();
        var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
        reservation.Stop();
        var oldTimeout = Environment.GetEnvironmentVariable("WS_HANDSHAKE_TIMEOUT_MS");
        Environment.SetEnvironmentVariable("WS_HANDSHAKE_TIMEOUT_MS", "300");
        try
        {
            using var server = new WebSockets(port);
            using var idle = new TcpClient();
            await idle.ConnectAsync(IPAddress.Loopback, port);

            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            int read;
            try { read = await idle.GetStream().ReadAsync(new byte[16], wait.Token); }
            catch (OperationCanceledException) { read = -1; }
            catch (IOException) { read = 0; }

            Assert.True(read == 0, "the relay closes a connection that sends no handshake");
        }
        finally
        {
            Environment.SetEnvironmentVariable("WS_HANDSHAKE_TIMEOUT_MS", oldTimeout);
        }
    }
}
