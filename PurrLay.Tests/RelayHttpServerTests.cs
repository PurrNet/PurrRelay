using System.Net;
using System.Net.Sockets;
using WatsonWebserver;
using WatsonWebserver.Core;
using Xunit;

namespace PurrLay.Tests;

public sealed class RelayHttpServerTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RebindsOnlyHttpWhenAcceptStopsOrTheListenerStopsAnswering(bool exit)
    {
        using var lease = new TcpListener(IPAddress.Loopback, 0);
        lease.Start();
        int port = ((IPEndPoint)lease.LocalEndpoint).Port;
        lease.Stop();
        var instance = Program.ProcessInstanceId;
        var rebound = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();
        var attempts = 0;
        Webserver? first = null;
        var unavailable = false;
        Webserver Create()
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 2) throw new IOException("transient bind failure");
            var server = new Webserver(new WebserverSettings("127.0.0.1", port), async ctx =>
            {
                ctx.Response.StatusCode = attempt == 1 && unavailable ? 503 : 200;
                await ctx.Response.Send(Program.ProcessInstanceId);
            });
            if (attempt == 1) first = server;
            else server.Events.ServerStarted += (_, _) => rebound.TrySetResult();
            return server;
        }

        using var client = new HttpClient(new SocketsHttpHandler { UseProxy = false });
        var url = $"http://127.0.0.1:{port}/ping";
        var running = RelayHttpServer.Start(Create, exit ? null : port, stop.Token, TimeSpan.FromMilliseconds(50));
        try
        {
            Assert.Equal(instance, await client.GetStringAsync(url));
            if (exit) first!.Stop();
            else unavailable = true;
            await rebound.Task.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(instance, await client.GetStringAsync(url));
            Assert.Equal(3, attempts);
        }
        finally
        {
            stop.Cancel();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    /// <summary>
    /// Games time a warm ping. When the relay hangs up after each one, every ping also pays for a new
    /// TCP and TLS connection and reads about three times the real latency.
    /// </summary>
    [Fact]
    public async Task PingsShareOneConnection()
    {
        var port = FreePort();
        using var stop = new CancellationTokenSource();
        var running = RelayHttpServer.Start(
            () => new Webserver(Program.HttpSettings("127.0.0.1", port), Program.HandleRouting), null, stop.Token);
        var connections = 0;
        using var client = CountingClient(() => Interlocked.Increment(ref connections));
        try
        {
            for (var i = 0; i < 3; i++)
            {
                using var reply = await client.GetAsync($"http://127.0.0.1:{port}/ping");
                Assert.Equal(HttpStatusCode.OK, reply.StatusCode);
                Assert.Equal("*", Assert.Single(reply.Headers.GetValues("Access-Control-Allow-Origin")));
            }
            Assert.Equal(1, connections);

            // Every other answer still ends its connection.
            using var other = await client.GetAsync($"http://127.0.0.1:{port}/unknown");
            Assert.True(other.Headers.ConnectionClose);
        }
        finally
        {
            stop.Cancel();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    /// <summary>The relay's check on itself must dial every time: a kept connection still answers when accepting has stopped.</summary>
    [Fact]
    public async Task TheRelaysOwnCheckOpensANewConnectionEachTime()
    {
        var port = FreePort();
        using var stop = new CancellationTokenSource();
        var peers = new System.Collections.Concurrent.ConcurrentDictionary<int, bool>();
        var pings = 0;
        var enough = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = RelayHttpServer.Start(() => new Webserver(Program.HttpSettings("127.0.0.1", port), async ctx =>
        {
            peers[ctx.Request.Source.Port] = true;
            await Program.HandleRouting(ctx);
            if (Interlocked.Increment(ref pings) == 3) enough.TrySetResult();
        }), port, stop.Token, TimeSpan.FromMilliseconds(50));
        try
        {
            await enough.Task.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.True(peers.Count >= 3, $"{peers.Count} connections for 3 checks");
        }
        finally
        {
            stop.Cancel();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static int FreePort()
    {
        using var lease = new TcpListener(IPAddress.Loopback, 0);
        lease.Start();
        return ((IPEndPoint)lease.LocalEndpoint).Port;
    }

    private static HttpClient CountingClient(Action connected) => new(new SocketsHttpHandler
    {
        UseProxy = false,
        ConnectCallback = async (context, cancel) =>
        {
            var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            try { await socket.ConnectAsync(context.DnsEndPoint, cancel); }
            catch { socket.Dispose(); throw; }
            connected();
            return new NetworkStream(socket, ownsSocket: true);
        }
    });
}
