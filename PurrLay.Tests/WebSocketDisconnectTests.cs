using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Newtonsoft.Json.Linq;
using Xunit;

namespace PurrLay.Tests;

public sealed class WebSocketDisconnectTests
{
    [Fact]
    public async Task SendingToMissingConnectionIsSafeAndRoomPeerAbortDisconnectsCleanly()
    {
        await using var host = await RoomTestHost.StartAsync();
        var wsServer = HTTPRestAPI.webServer!;
        Assert.True(wsServer.IsReady);
        Assert.True(wsServer.port > 0);

        // Sending to an unknown connection (1-span or 2-span) is a safe no-op.
        wsServer.SendOne(999_999, new byte[] { 1, 2, 3, 4 });
        wsServer.SendOne(999_999, new byte[] { 1, 2 }, new byte[] { 3, 4 });

        var hostSecret = await Lobby.CreateRoom(host.Region, host.Name);
        var hostPlayer = host.Authenticate(hostSecret);
        var room = host.CurrentRoom();
        var connectionsBeforeClient = Transport.GetTransportConnectionCount();

        using var client = new ClientWebSocket();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await client.ConnectAsync(new Uri($"ws://127.0.0.1:{wsServer.port}/"), timeout.Token);

        var authJson = new JObject
        {
            ["roomName"] = host.Name,
            ["clientSecret"] = room.clientSecret
        }.ToString();
        await client.SendAsync(Encoding.UTF8.GetBytes(authJson), WebSocketMessageType.Binary, true, timeout.Token);

        var authReply = new byte[16];
        var received = await client.ReceiveAsync(authReply, timeout.Token);
        Assert.Equal(WebSocketMessageType.Binary, received.MessageType);
        Assert.Equal(1, received.Count);
        Assert.Equal((byte)SERVER_PACKET_TYPE.SERVER_AUTHENTICATED, authReply[0]);

        await RoomTestHost.WaitUntilAsync(() => Transport.GetRoomMembers(room.roomId).Count == 2);
        var wsMember = Transport.GetRoomMembers(room.roomId).Single(m => !m.IsHost).Player;
        Assert.False(wsMember.isUdp);

        // Exercise 2-span SendOne on WebSockets directly while the peer is connected.
        var prefix = new byte[] { 0x11, 0x22, 0x33, 0x44, 0x55 };
        var body = new byte[] { 0xAA, 0xBB, 0xCC };
        wsServer.SendOne(wsMember.connId, prefix, body);
        var twoSpanBuf = new byte[32];
        var twoSpanRecv = await client.ReceiveAsync(twoSpanBuf, timeout.Token);
        Assert.Equal(WebSocketMessageType.Binary, twoSpanRecv.MessageType);
        Assert.True(twoSpanRecv.EndOfMessage);
        Assert.Equal(prefix.Concat(body).ToArray(), twoSpanBuf[..twoSpanRecv.Count]);

        // Abrupt peer drop cleans up room membership, notifies the host, and releases the transport count.
        client.Abort();
        await RoomTestHost.WaitUntilAsync(() =>
            Transport.GetRoomMembers(room.roomId).Count == 1 &&
            Transport.GetTransportConnectionCount() == connectionsBeforeClient &&
            host.Udp.Packets.Any(packet =>
                packet.Connection == hostPlayer.connId &&
                packet.Data.Length == 5 &&
                packet.Data[0] == (byte)SERVER_PACKET_TYPE.SERVER_CLIENT_DISCONNECTED &&
                BinaryPrimitives.ReadInt32LittleEndian(packet.Data.AsSpan(1, 4)) == wsMember.connId));

        // Sending after disconnect is also a safe no-op.
        wsServer.SendOne(wsMember.connId, new byte[] { 9, 8, 7 });
        wsServer.SendOne(wsMember.connId, new byte[] { 9 }, new byte[] { 8, 7 });
    }

    /// <summary>
    /// A peer that stays connected but stops reading must not grow the relay's send queue without end.
    /// Past RELAY_WS_SEND_QUEUE_BYTES it is closed; a peer that keeps reading the same stream stays open.
    /// </summary>
    [Fact]
    public async Task APeerThatStopsReadingIsClosedOnceItsSendQueueIsFull()
    {
        var oldQueueLimit = Environment.GetEnvironmentVariable("RELAY_WS_SEND_QUEUE_BYTES");
        Environment.SetEnvironmentVariable("RELAY_WS_SEND_QUEUE_BYTES", (256 * 1024).ToString());

        var nextId = 0;
        var connected = new ConcurrentDictionary<int, bool>();
        var disconnectCounts = new ConcurrentDictionary<int, int>();
        using var server = new AsyncWebSocketServer(
            port: 0,
            reserveConnId: () => Interlocked.Increment(ref nextId),
            onData: (_, _) => { },
            onDisconnect: id =>
            {
                connected.TryRemove(id, out _);
                disconnectCounts.AddOrUpdate(id, 1, (_, c) => c + 1);
            },
            onConnect: id => connected[id] = true);

        using var stop = new CancellationTokenSource();
        var payload = new byte[32 * 1024];
        // The reading peer is sent more only once it has received nearly all of what it was sent, so its queue
        // stays far below the limit however slow the machine is. The stalled one is sent to without a pause.
        const int maxOutstanding = 2;
        int stalledId = 0, readingId = 0;
        long sentToReader = 0, receivedByReader = 0;
        var pump = Task.Run(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                if (connected.ContainsKey(Volatile.Read(ref stalledId)))
                    server.SendOne(stalledId, payload);
                if (connected.ContainsKey(Volatile.Read(ref readingId)) &&
                    sentToReader - Interlocked.Read(ref receivedByReader) < maxOutstanding * payload.Length)
                {
                    server.SendOne(readingId, payload);
                    sentToReader += payload.Length;
                }
                Thread.Sleep(1);
            }
        });

        using var stalled = new ClientWebSocket();
        using var reading = new ClientWebSocket();
        try
        {
            await stalled.ConnectAsync(new Uri($"ws://127.0.0.1:{server.BoundPort}/"), CancellationToken.None);
            await RoomTestHost.WaitUntilAsync(() => connected.Count == 1);
            var firstId = connected.Keys.Single();

            await reading.ConnectAsync(new Uri($"ws://127.0.0.1:{server.BoundPort}/"), CancellationToken.None);
            await RoomTestHost.WaitUntilAsync(() => connected.Count == 2);
            Volatile.Write(ref readingId, connected.Keys.Single(id => id != firstId));
            Volatile.Write(ref stalledId, firstId);
            var reader = Task.Run(async () =>
            {
                var buffer = new byte[64 * 1024];
                while (reading.State == WebSocketState.Open)
                {
                    try { Interlocked.Add(ref receivedByReader, (await reading.ReceiveAsync(buffer, CancellationToken.None)).Count); }
                    catch { break; }
                }
            });

            // The stalled peer's socket buffers fill, then its TX queue hits 256 KiB, then the server closes it.
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (connected.ContainsKey(stalledId) && DateTime.UtcNow < deadline)
                await Task.Delay(20);
            Assert.False(connected.ContainsKey(stalledId), "the peer that stopped reading is still connected");
            Assert.Equal(1, disconnectCounts.GetValueOrDefault(stalledId));

            Assert.Single(connected);
            Assert.Equal(WebSocketState.Open, reading.State);
            Assert.True(Interlocked.Read(ref receivedByReader) > 0, "the peer that kept reading received nothing");
            reading.Abort();
            await Task.WhenAny(reader, Task.Delay(5000));
            await RoomTestHost.WaitUntilAsync(() => connected.IsEmpty);
            Assert.All(disconnectCounts.Values, count => Assert.Equal(1, count));
        }
        finally
        {
            stop.Cancel();
            await pump;
            stalled.Abort();
            server.Dispose();
            Environment.SetEnvironmentVariable("RELAY_WS_SEND_QUEUE_BYTES", oldQueueLimit);
        }
    }

    /// <summary>
    /// Peers aborting mid-write must never throw unhandled exceptions, double-return pooled TX buffers,
    /// leak disconnect callbacks, or take the server down.
    /// </summary>
    [Fact]
    public async Task PlayersDroppingWhileTheServerWritesToThemDoNotTakeTheServerDown()
    {
        var nextId = 0;
        var connected = new ConcurrentDictionary<int, bool>();
        var disconnectCounts = new ConcurrentDictionary<int, int>();

        AsyncWebSocketServer? serverRef = null;
        using var server = new AsyncWebSocketServer(
            port: 0,
            reserveConnId: () => Interlocked.Increment(ref nextId),
            onData: (id, data) => serverRef?.SendOne(id, data),
            onDisconnect: id =>
            {
                connected.TryRemove(id, out _);
                disconnectCounts.AddOrUpdate(id, 1, (_, c) => c + 1);
            },
            onConnect: id => connected[id] = true);
        serverRef = server;

        using var stop = new CancellationTokenSource();
        var payload = new byte[8 * 1024];
        var pump = Task.Run(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                foreach (var id in connected.Keys)
                    server.SendOne(id, payload);
                Thread.Sleep(1);
            }
        });

        try
        {
            const int rounds = 25;
            const int peersPerRound = 24;

            for (var round = 0; round < rounds; round++)
            {
                var sockets = Enumerable.Range(0, peersPerRound).Select(_ => new ClientWebSocket()).ToList();
                await Task.WhenAll(sockets.Select(s =>
                    s.ConnectAsync(new Uri($"ws://127.0.0.1:{server.BoundPort}/"), CancellationToken.None)));
                await RoomTestHost.WaitUntilAsync(() => connected.Count >= sockets.Count);
                await Task.Delay(20); // let the server's writes pile up
                foreach (var s in sockets)
                {
                    s.Abort(); // the player's network goes away mid-write
                    s.Dispose();
                }
                await RoomTestHost.WaitUntilAsync(() => connected.IsEmpty);
            }

            Assert.Equal(rounds * peersPerRound, disconnectCounts.Count);
            Assert.All(disconnectCounts.Values, count => Assert.Equal(1, count));

            // Stop background flood and verify the server is still cleanly serving new clients.
            stop.Cancel();
            await pump;

            using var last = new ClientWebSocket();
            await last.ConnectAsync(new Uri($"ws://127.0.0.1:{server.BoundPort}/"), CancellationToken.None);
            Assert.Equal(WebSocketState.Open, last.State);
            var probe = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF };
            await last.SendAsync(probe, WebSocketMessageType.Binary, true, CancellationToken.None);
            var reply = new byte[16];
            var res = await last.ReceiveAsync(reply, CancellationToken.None);
            Assert.Equal(probe, reply[..res.Count]);
            last.Abort();
        }
        finally
        {
            stop.Cancel();
            await pump;
            server.Dispose();
        }
    }

    [Fact]
    public void SimdUnmaskMatchesReferenceAcrossLengthsOffsetsAndMasks()
    {
        int[] lengths = [0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 95, 96, 127, 128, 255, 513, 1024, 1500];
        int[] offsets = [0, 1, 2, 3, 5, 7, 13, 17];
        byte[][] masks =
        [
            [0x00, 0x00, 0x00, 0x00],
            [0xFF, 0xFF, 0xFF, 0xFF],
            [0x12, 0x34, 0x56, 0x78],
            [0xA5, 0x5A, 0x0F, 0xF0]
        ];

        const byte sentinel = 0xCC;

        foreach (var mask in masks)
        {
            uint mask32 = Unsafe.ReadUnaligned<uint>(ref mask[0]);
            foreach (var offset in offsets)
            {
                foreach (var len in lengths)
                {
                    var buf = new byte[offset + len + 19];
                    Array.Fill(buf, sentinel);

                    var expected = new byte[len];
                    for (int i = 0; i < len; i++)
                    {
                        byte orig = (byte)((i * 31 + offset * 7 + mask[i & 3]) & 0xFF);
                        buf[offset + i] = orig;
                        expected[i] = (byte)(orig ^ mask[i & 3]);
                    }

                    AsyncWebSocketServer.UnmaskInPlace(buf.AsSpan(offset, len), mask32);

                    for (int i = 0; i < offset; i++)
                        Assert.Equal(sentinel, buf[i]);
                    for (int i = 0; i < len; i++)
                        Assert.Equal(expected[i], buf[offset + i]);
                    for (int i = offset + len; i < buf.Length; i++)
                        Assert.Equal(sentinel, buf[i]);
                }
            }
        }
    }

    [Fact]
    public async Task FragmentedFramesPingPongPipeliningTwoSpanSendAndProtocolRejections()
    {
        var nextId = 0;
        var received = new ConcurrentQueue<(int ConnId, byte[] Data)>();
        var disconnected = new ConcurrentDictionary<int, int>();

        using var server = new AsyncWebSocketServer(
            port: 0,
            reserveConnId: () => Interlocked.Increment(ref nextId),
            onData: (id, data) => received.Enqueue((id, data.ToArray())),
            onDisconnect: id => disconnected.AddOrUpdate(id, 1, (_, c) => c + 1));

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var ct = timeout.Token;

        // 1. Handshake with lowercase key, duplicate unrelated headers, RFC 6455 test vector, AND pipelined binary frame
        using (var tcp = new TcpClient { NoDelay = true })
        {
            await tcp.ConnectAsync(IPAddress.Loopback, server.BoundPort, ct);
            var stream = tcp.GetStream();

            var upgrade = Encoding.ASCII.GetBytes(
                "GET /relay HTTP/1.1\r\n" +
                "Host: 127.0.0.1\r\n" +
                "X-Dup: first\r\n" +
                "X-Dup: second\r\n" +
                "Upgrade: websocket\r\n" +
                "Connection: Upgrade\r\n" +
                "sec-websocket-key:  dGhlIHNhbXBsZSBub25jZQ==  \r\n" +
                "Sec-WebSocket-Version: 13\r\n\r\n");
            var pipelinedPayload = "pipelined-hello"u8.ToArray();
            var pipelinedFrame = BuildMaskedFrame(fin: true, opcode: 0x2, pipelinedPayload, [0x37, 0xFA, 0x21, 0x3D]);

            var combined = new byte[upgrade.Length + pipelinedFrame.Length];
            upgrade.CopyTo(combined, 0);
            pipelinedFrame.CopyTo(combined, upgrade.Length);
            await stream.WriteAsync(combined, ct);

            var responseText = await ReadHttpResponseHeadersAsync(stream, ct);
            Assert.Contains("HTTP/1.1 101 Switching Protocols\r\n", responseText);
            Assert.Contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n", responseText);

            await RoomTestHost.WaitUntilAsync(() => !received.IsEmpty);
            Assert.True(received.TryDequeue(out var firstMsg));
            int connId = firstMsg.ConnId;
            Assert.Equal(pipelinedPayload, firstMsg.Data);

            // 2. Fragmented binary message across 3 frames with interleaved Ping (expects Pong) and Pong (ignored)
            await stream.WriteAsync(BuildMaskedFrame(fin: false, opcode: 0x2, "hello "u8, [0x11, 0x22, 0x33, 0x44]), ct);
            var pingBody = "ping-echo-42"u8.ToArray();
            await stream.WriteAsync(BuildMaskedFrame(fin: true, opcode: 0x9, pingBody, [0xAA, 0xBB, 0xCC, 0xDD]), ct);

            var pong = await ReadServerFrameAsync(stream, ct);
            Assert.Equal((byte)0x8A, pong.FirstByte);
            Assert.False(pong.Masked);
            Assert.Equal(pingBody, pong.Payload);

            await stream.WriteAsync(BuildMaskedFrame(fin: false, opcode: 0x0, "fragmented "u8, [0x01, 0x02, 0x03, 0x04]), ct);
            await stream.WriteAsync(BuildMaskedFrame(fin: true, opcode: 0xA, "pong"u8, [0x05, 0x06, 0x07, 0x08]), ct);
            await stream.WriteAsync(BuildMaskedFrame(fin: true, opcode: 0x0, "world!"u8, [0x99, 0x88, 0x77, 0x66]), ct);

            await RoomTestHost.WaitUntilAsync(() => !received.IsEmpty);
            Assert.True(received.TryDequeue(out var fragMsg));
            Assert.Equal(connId, fragMsg.ConnId);
            Assert.Equal("hello fragmented world!"u8.ToArray(), fragMsg.Data);

            // 3. Large (> 4 KiB) extended-length (16-bit) binary frame exercising rxBuf growth
            var bigPayload = new byte[20_000];
            for (int i = 0; i < bigPayload.Length; i++)
                bigPayload[i] = (byte)((i * 13 + 7) & 0xFF);
            await stream.WriteAsync(BuildMaskedFrame(fin: true, opcode: 0x2, bigPayload, [0x42, 0x9E, 0x17, 0xC3]), ct);

            await RoomTestHost.WaitUntilAsync(() => !received.IsEmpty);
            Assert.True(received.TryDequeue(out var bigMsg));
            Assert.Equal(bigPayload, bigMsg.Data);

            // 4. Two-span SendOne(connId, prefix, payload): small (<= 125 B), extended (> 125 B), and prefix-only
            var prefix = new byte[] { 0x05, 0x10, 0x20, 0x30, 0x40 };
            var smallBody = new byte[20];
            for (int i = 0; i < smallBody.Length; i++) smallBody[i] = (byte)(i + 1);
            server.SendOne(connId, prefix, smallBody);

            var smallFrame = await ReadServerFrameAsync(stream, ct);
            Assert.Equal((byte)0x82, smallFrame.FirstByte);
            Assert.False(smallFrame.Masked);
            Assert.Equal(prefix.Concat(smallBody).ToArray(), smallFrame.Payload);

            var mediumBody = new byte[300];
            for (int i = 0; i < mediumBody.Length; i++) mediumBody[i] = (byte)((i * 3) & 0xFF);
            server.SendOne(connId, prefix, mediumBody);

            var mediumFrame = await ReadServerFrameAsync(stream, ct);
            Assert.Equal((byte)0x82, mediumFrame.FirstByte);
            Assert.False(mediumFrame.Masked);
            Assert.Equal(prefix.Concat(mediumBody).ToArray(), mediumFrame.Payload);

            server.SendOne(connId, prefix, ReadOnlySpan<byte>.Empty);
            var prefixOnlyFrame = await ReadServerFrameAsync(stream, ct);
            Assert.Equal((byte)0x82, prefixOnlyFrame.FirstByte);
            Assert.False(prefixOnlyFrame.Masked);
            Assert.Equal(prefix, prefixOnlyFrame.Payload);

            // 5. Clean Close frame disconnects once
            await stream.WriteAsync(BuildMaskedFrame(fin: true, opcode: 0x8, ReadOnlySpan<byte>.Empty, [1, 2, 3, 4]), ct);
            await RoomTestHost.WaitUntilAsync(() => disconnected.GetValueOrDefault(connId) == 1);
        }

        // 6. Protocol error rejections (non-GET, missing key, unmasked frame, text opcode, RSV bits, unexpected continuation)
        await AssertHandshakeRejectedAsync(server.BoundPort,
            "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n", ct);
        await AssertHandshakeRejectedAsync(server.BoundPort,
            "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n\r\n", ct);

        // Unmasked client binary frame -> rejected
        await AssertFrameRejectedAsync(server.BoundPort, [0x82, 0x03, 1, 2, 3], disconnected, ct);
        // Text frame (opcode 0x1) -> rejected
        await AssertFrameRejectedAsync(server.BoundPort, BuildMaskedFrame(true, 0x1, "txt"u8, [1, 2, 3, 4]), disconnected, ct);
        // Non-zero RSV1 bit -> rejected
        var rsvFrame = BuildMaskedFrame(true, 0x2, "rsv"u8, [1, 2, 3, 4]);
        rsvFrame[0] |= 0x40;
        await AssertFrameRejectedAsync(server.BoundPort, rsvFrame, disconnected, ct);
        // Unexpected continuation frame -> rejected
        await AssertFrameRejectedAsync(server.BoundPort, BuildMaskedFrame(true, 0x0, "cont"u8, [1, 2, 3, 4]), disconnected, ct);
    }

    [Fact]
    public void EpollEventStructLayoutsAndFlushMsClampingMatchSpec()
    {
        // Linux kernel ABI: x86_64 struct epoll_event is packed (12 bytes); arm64 is naturally aligned (16 bytes).
        Assert.Equal(12, Unsafe.SizeOf<AsyncWebSocketServer.EpollEventX64>());
        Assert.Equal((nint)0, Marshal.OffsetOf<AsyncWebSocketServer.EpollEventX64>(nameof(AsyncWebSocketServer.EpollEventX64.Events)));
        Assert.Equal((nint)4, Marshal.OffsetOf<AsyncWebSocketServer.EpollEventX64>(nameof(AsyncWebSocketServer.EpollEventX64.Data)));

        Assert.Equal(16, Unsafe.SizeOf<AsyncWebSocketServer.EpollEventArm64>());
        Assert.Equal((nint)0, Marshal.OffsetOf<AsyncWebSocketServer.EpollEventArm64>(nameof(AsyncWebSocketServer.EpollEventArm64.Events)));
        Assert.Equal((nint)8, Marshal.OffsetOf<AsyncWebSocketServer.EpollEventArm64>(nameof(AsyncWebSocketServer.EpollEventArm64.Data)));

        var oldFlush = Environment.GetEnvironmentVariable("RELAY_WS_FLUSH_MS");
        try
        {
            Environment.SetEnvironmentVariable("RELAY_WS_FLUSH_MS", "-5");
            using (var sLow = new AsyncWebSocketServer(0, () => 1, (_, _) => { }, _ => { }))
                Assert.Equal(0, sLow.FlushMs);

            Environment.SetEnvironmentVariable("RELAY_WS_FLUSH_MS", "99");
            using (var sHigh = new AsyncWebSocketServer(0, () => 1, (_, _) => { }, _ => { }))
                Assert.Equal(AsyncWebSocketServer.MaxFlushMs, sHigh.FlushMs);

            Environment.SetEnvironmentVariable("RELAY_WS_FLUSH_MS", "4");
            using (var sMid = new AsyncWebSocketServer(0, () => 1, (_, _) => { }, _ => { }))
                Assert.Equal(4, sMid.FlushMs);
        }
        finally
        {
            Environment.SetEnvironmentVariable("RELAY_WS_FLUSH_MS", oldFlush);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task SilentPeerKickSplitFramesCoalescedFlushSlowlorisAndDisposeWorkCleanly(int flushMs)
    {
        var nextId = 0;
        var connected = new ConcurrentDictionary<int, bool>();
        var disconnected = new ConcurrentDictionary<int, int>();
        var received = new ConcurrentQueue<(int ConnId, byte[] Data)>();

        using var server = new AsyncWebSocketServer(
            port: 0,
            reserveConnId: () => Interlocked.Increment(ref nextId),
            onData: (id, data) => received.Enqueue((id, data.ToArray())),
            onDisconnect: id =>
            {
                connected.TryRemove(id, out _);
                disconnected.AddOrUpdate(id, 1, (_, c) => c + 1);
            },
            onConnect: id => connected[id] = true,
            handshakeTimeoutMs: 400,
            flushMs: flushMs);

        Assert.Equal(flushMs, server.FlushMs);
        bool expectEpoll = OperatingSystem.IsLinux() &&
                           RuntimeInformation.ProcessArchitecture is Architecture.X64 or Architecture.Arm64;
        Assert.Equal(expectEpoll, server.UsesEpollReactor);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var ct = timeout.Token;

        // 1. Silent peer kicked by server disconnects promptly with exactly one onDisconnect callback.
        using (var silent = new ClientWebSocket())
        {
            await silent.ConnectAsync(new Uri($"ws://127.0.0.1:{server.BoundPort}/"), ct);
            await RoomTestHost.WaitUntilAsync(() => connected.Count == 1);
            int silentId = connected.Keys.Single();

            server.KickClient(silentId);
            await RoomTestHost.WaitUntilAsync(() => !connected.ContainsKey(silentId));
            Assert.Equal(1, disconnected.GetValueOrDefault(silentId));
        }

        // 2. Slowloris partial HTTP upgrade times out and closes cleanly without invoking onDisconnect.
        int disconnectsBeforeSlowloris = disconnected.Count;
        using (var slowloris = new TcpClient { NoDelay = true })
        {
            await slowloris.ConnectAsync(IPAddress.Loopback, server.BoundPort, ct);
            var slowStream = slowloris.GetStream();
            await slowStream.WriteAsync("GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n"u8.ToArray(), ct);

            int read;
            try { read = await slowStream.ReadAsync(new byte[32], ct); }
            catch (IOException) { read = 0; }
            Assert.Equal(0, read);
            Assert.Equal(disconnectsBeforeSlowloris, disconnected.Count);
        }

        // 3. Split-frame RX carryover + coalesced small TX + >=1400B immediate TX + clean Dispose while connected.
        using var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(IPAddress.Loopback, server.BoundPort, ct);
        var stream = tcp.GetStream();

        var upgrade = Encoding.ASCII.GetBytes(
            "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n");
        await stream.WriteAsync(upgrade, ct);
        var resp = await ReadHttpResponseHeadersAsync(stream, ct);
        Assert.Contains("101 Switching Protocols", resp);

        await RoomTestHost.WaitUntilAsync(() => connected.Count == 1);
        int activeId = connected.Keys.Single();

        // Send a 5,000-byte masked frame trickled across multiple TCP writes (1 B header, 3 B, 4 B mask, then body chunks).
        var splitPayload = new byte[5000];
        for (int i = 0; i < splitPayload.Length; i++)
            splitPayload[i] = (byte)((i * 29 + 3) & 0xFF);
        var splitFrame = BuildMaskedFrame(fin: true, opcode: 0x2, splitPayload, [0x51, 0xA2, 0x33, 0xC4]);

        int[] chunkSizes = [1, 3, 4, 512, 1500, splitFrame.Length - (1 + 3 + 4 + 512 + 1500)];
        int pos = 0;
        foreach (int chunk in chunkSizes)
        {
            await stream.WriteAsync(splitFrame.AsMemory(pos, chunk), ct);
            pos += chunk;
            await Task.Delay(5, ct);
        }

        await RoomTestHost.WaitUntilAsync(() => !received.IsEmpty);
        Assert.True(received.TryDequeue(out var splitMsg));
        Assert.Equal(activeId, splitMsg.ConnId);
        Assert.Equal(splitPayload, splitMsg.Data);

        // Send 10 small frames (< 1400 B, coalesced when flushMs > 0) followed by 2 large frames (> 1400 B, immediate flush).
        var expectedFrames = new List<byte[]>(12);
        for (int i = 0; i < 10; i++)
        {
            var msg = new byte[48];
            Array.Fill(msg, (byte)(i + 1));
            expectedFrames.Add(msg);
            server.SendOne(activeId, msg);
        }

        for (int i = 0; i < 2; i++)
        {
            var big = new byte[2048];
            for (int j = 0; j < big.Length; j++)
                big[j] = (byte)((j + i * 17) & 0xFF);
            expectedFrames.Add(big);
            server.SendOne(activeId, big);
        }

        for (int i = 0; i < expectedFrames.Count; i++)
        {
            var frame = await ReadServerFrameAsync(stream, ct);
            Assert.Equal((byte)0x82, frame.FirstByte);
            Assert.False(frame.Masked);
            Assert.Equal(expectedFrames[i], frame.Payload);
        }

        // 4. Disposing the server while activeId is still open cleanly closes it and fires onDisconnect exactly once.
        server.Dispose();
        await RoomTestHost.WaitUntilAsync(() => !connected.ContainsKey(activeId));
        Assert.Equal(1, disconnected.GetValueOrDefault(activeId));
        Assert.All(disconnected.Values, count => Assert.Equal(1, count));

        int eofRead;
        try { eofRead = await stream.ReadAsync(new byte[16], ct); }
        catch (IOException) { eofRead = 0; }
        Assert.Equal(0, eofRead);
    }

    private static async Task AssertHandshakeRejectedAsync(int port, string rawHttp, CancellationToken ct)
    {
        using var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(IPAddress.Loopback, port, ct);
        var stream = tcp.GetStream();
        await stream.WriteAsync(Encoding.ASCII.GetBytes(rawHttp), ct);

        int read;
        try { read = await stream.ReadAsync(new byte[32], ct); }
        catch (IOException) { read = 0; }
        Assert.Equal(0, read);
    }

    private static async Task AssertFrameRejectedAsync(
        int port,
        byte[] badFrame,
        ConcurrentDictionary<int, int> disconnected,
        CancellationToken ct)
    {
        int disconnectsBefore = disconnected.Count;
        using var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(IPAddress.Loopback, port, ct);
        var stream = tcp.GetStream();

        var upgrade = Encoding.ASCII.GetBytes(
            "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n");
        await stream.WriteAsync(upgrade, ct);
        var resp = await ReadHttpResponseHeadersAsync(stream, ct);
        Assert.Contains("101 Switching Protocols", resp);

        await stream.WriteAsync(badFrame, ct);
        int read;
        try { read = await stream.ReadAsync(new byte[32], ct); }
        catch (IOException) { read = 0; }
        Assert.Equal(0, read);
        await RoomTestHost.WaitUntilAsync(() => disconnected.Count > disconnectsBefore);
    }

    private static byte[] BuildMaskedFrame(bool fin, byte opcode, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> mask)
    {
        int headerLen = 2 + (payload.Length <= 125 ? 0 : (payload.Length <= ushort.MaxValue ? 2 : 8)) + 4;
        var frame = new byte[headerLen + payload.Length];
        int pos = 0;
        frame[pos++] = (byte)((fin ? 0x80 : 0x00) | (opcode & 0x0F));
        if (payload.Length <= 125)
        {
            frame[pos++] = (byte)(0x80 | payload.Length);
        }
        else if (payload.Length <= ushort.MaxValue)
        {
            frame[pos++] = 0x80 | 126;
            frame[pos++] = (byte)(payload.Length >> 8);
            frame[pos++] = (byte)payload.Length;
        }
        else
        {
            frame[pos++] = 0x80 | 127;
            BinaryPrimitives.WriteUInt64BigEndian(frame.AsSpan(pos, 8), (ulong)payload.Length);
            pos += 8;
        }

        mask[..4].CopyTo(frame.AsSpan(pos, 4));
        pos += 4;
        for (int i = 0; i < payload.Length; i++)
            frame[pos + i] = (byte)(payload[i] ^ mask[i & 3]);

        return frame;
    }

    private static async Task<string> ReadHttpResponseHeadersAsync(NetworkStream stream, CancellationToken ct)
    {
        var buf = new byte[1024];
        int total = 0;
        while (total < buf.Length)
        {
            int n = await stream.ReadAsync(buf.AsMemory(total, 1), ct);
            if (n == 0)
                throw new EndOfStreamException("Connection closed before HTTP response completed");
            total += n;
            if (total >= 4 && buf.AsSpan(total - 4, 4).SequenceEqual("\r\n\r\n"u8))
                return Encoding.ASCII.GetString(buf, 0, total);
        }
        throw new InvalidDataException("HTTP response headers exceeded 1024 bytes");
    }

    private static async Task<(byte FirstByte, bool Masked, byte[] Payload)> ReadServerFrameAsync(
        NetworkStream stream, CancellationToken ct)
    {
        var hdr = new byte[2];
        await ReadExactAsync(stream, hdr, 0, 2, ct);
        byte b0 = hdr[0];
        byte b1 = hdr[1];
        bool masked = (b1 & 0x80) != 0;
        int len7 = b1 & 0x7F;
        int payloadLen;
        if (len7 < 126)
        {
            payloadLen = len7;
        }
        else if (len7 == 126)
        {
            var ext = new byte[2];
            await ReadExactAsync(stream, ext, 0, 2, ct);
            payloadLen = (ext[0] << 8) | ext[1];
        }
        else
        {
            var ext = new byte[8];
            await ReadExactAsync(stream, ext, 0, 8, ct);
            payloadLen = (int)BinaryPrimitives.ReadUInt64BigEndian(ext);
        }

        var mask = masked ? new byte[4] : null;
        if (mask != null)
            await ReadExactAsync(stream, mask, 0, 4, ct);

        var payload = new byte[payloadLen];
        if (payloadLen > 0)
            await ReadExactAsync(stream, payload, 0, payloadLen, ct);

        if (mask != null)
        {
            for (int i = 0; i < payloadLen; i++)
                payload[i] ^= mask[i & 3];
        }

        return (b0, masked, payload);
    }

    private static async Task ReadExactAsync(NetworkStream stream, byte[] buffer, int offset, int count, CancellationToken ct)
    {
        int read = 0;
        while (read < count)
        {
            int n = await stream.ReadAsync(buffer.AsMemory(offset + read, count - read), ct);
            if (n == 0)
                throw new EndOfStreamException($"Expected {count} bytes, got {read}");
            read += n;
        }
    }
}
