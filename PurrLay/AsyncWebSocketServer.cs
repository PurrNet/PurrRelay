using System.Buffers;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Security.Cryptography;

namespace PurrLay;

/// <summary>
/// High-performance, zero-thread-per-connection, raw-<see cref="Socket"/> RFC 6455 WebSocket server.
/// Uses async HTTP/1.1 upgrade handshakes, SIMD in-place unmasking, direct inline frame dispatch,
/// and coalescing TX. On 64-bit Linux (x86_64 and arm64), post-handshake connections run on a single
/// dedicated <c>epoll</c> reactor thread with configurable TX micro-batch coalescing (<c>RELAY_WS_FLUSH_MS</c>);
/// other platforms use the async <see cref="Socket"/> RX/TX loop.
/// </summary>
internal sealed class AsyncWebSocketServer : IDisposable
{
    public const int MaxPayloadSize = ushort.MaxValue;
    public const int MaxHandshakeBytes = 5000;
    public const long DefaultMaxQueuedBytes = 4L * 1024 * 1024;
    public const long MinMaxQueuedBytes = 64L * 1024;
    public const int DefaultHandshakeTimeoutMs = 10_000;
    public const int DefaultFlushMs = 0;
    public const int MaxFlushMs = 20;

    private const int InitialBufferSize = 4096;
    private const int MaxHeaderBytes = 14; // 2 base + 8 extended length + 4 mask
    private const int MaxFrameBytes = MaxPayloadSize + MaxHeaderBytes;
    private const int MaxControlPayloadSize = 125;
    private const int HandshakeResponseCapacity = 256;
    private const int ListenBacklog = 512;
    private const int TxShrinkThreshold = 64 * 1024;
    private const int MaxSyncFlushBatches = 16;
    private const int ImmediateFlushThresholdBytes = 1400;
    private const int MaxEpollEvents = 128;
    private const int MaxRxBytesPerTurn = 64 * 1024;
    private const int MaxTxBatchesPerTurn = 16;

    private readonly Socket _listener;
    private readonly CancellationTokenSource _stopping = new();
    private readonly ConcurrentDictionary<int, WsConnection> _connections = new();
    private readonly Func<int> _reserveConnId;
    private readonly Action<int, ArraySegment<byte>> _onData;
    private readonly Action<int> _onDisconnect;
    private readonly Action<int>? _onConnect;
    private readonly int _handshakeTimeoutMs;
    private readonly long _maxQueuedBytes;
    private readonly int _flushMs;
    private readonly LinuxEpollReactor? _reactor;
    private int _disposed;

    public int BoundPort { get; }
    public bool IsActive => Volatile.Read(ref _disposed) == 0;
    internal int FlushMs => _flushMs;
    internal bool UsesEpollReactor => _reactor != null;

    public AsyncWebSocketServer(
        int port,
        Func<int> reserveConnId,
        Action<int, ArraySegment<byte>> onData,
        Action<int> onDisconnect,
        Action<int>? onConnect = null,
        long? maxQueuedBytes = null,
        int? handshakeTimeoutMs = null,
        int? flushMs = null)
    {
        _reserveConnId = reserveConnId ?? throw new ArgumentNullException(nameof(reserveConnId));
        _onData = onData ?? throw new ArgumentNullException(nameof(onData));
        _onDisconnect = onDisconnect ?? throw new ArgumentNullException(nameof(onDisconnect));
        _onConnect = onConnect;

        _handshakeTimeoutMs = Math.Max(0,
            handshakeTimeoutMs ?? PurrBalancer.Env.TryGetIntOrDefault("WS_HANDSHAKE_TIMEOUT_MS", DefaultHandshakeTimeoutMs));
        _maxQueuedBytes = Math.Max(MinMaxQueuedBytes, maxQueuedBytes ?? ReadMaxQueuedBytes());
        _flushMs = Math.Clamp(
            flushMs ?? PurrBalancer.Env.TryGetIntOrDefault("RELAY_WS_FLUSH_MS", DefaultFlushMs),
            0, MaxFlushMs);

        _listener = CreateListener(port);
        BoundPort = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        _reactor = LinuxEpollReactor.TryCreate(this, _flushMs);

        // Start async accept loop on the ThreadPool so constructor returns immediately.
        _ = Task.Run(AcceptLoopAsync);
    }

    private static long ReadMaxQueuedBytes()
    {
        if (PurrBalancer.Env.TryGetValue("RELAY_WS_SEND_QUEUE_BYTES", out var text) &&
            !string.IsNullOrEmpty(text) && long.TryParse(text, out var value))
            return Math.Max(MinMaxQueuedBytes, value);
        return DefaultMaxQueuedBytes;
    }

    private static Socket CreateListener(int port)
    {
        if (ListenAddress.LoopbackOnly)
        {
            var loopback = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                loopback.Bind(new IPEndPoint(IPAddress.Loopback, port));
                loopback.Listen(ListenBacklog);
                return loopback;
            }
            catch
            {
                loopback.Dispose();
                throw;
            }
        }

        if (Socket.OSSupportsIPv6)
        {
            var dual = new Socket(AddressFamily.InterNetworkV6, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                dual.DualMode = true;
                dual.Bind(new IPEndPoint(IPAddress.IPv6Any, port));
                dual.Listen(ListenBacklog);
                return dual;
            }
            catch (SocketException ex) when (ex.SocketErrorCode is SocketError.AddressFamilyNotSupported
                                                                or SocketError.ProtocolNotSupported)
            {
                dual.Dispose();
            }
            catch
            {
                dual.Dispose();
                throw;
            }
        }

        var v4 = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            v4.Bind(new IPEndPoint(IPAddress.Any, port));
            v4.Listen(ListenBacklog);
            return v4;
        }
        catch
        {
            v4.Dispose();
            throw;
        }
    }

    public void SendOne(int connId, ReadOnlySpan<byte> payload)
        => SendOne(connId, ReadOnlySpan<byte>.Empty, payload, deferFlush: false);

    public void SendOneDeferred(int connId, ReadOnlySpan<byte> payload)
        => SendOne(connId, ReadOnlySpan<byte>.Empty, payload, deferFlush: true);

    public void SendOne(int connId, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload, bool deferFlush = false)
    {
        if (prefix.IsEmpty && payload.IsEmpty)
            return;

        if (Volatile.Read(ref _disposed) != 0)
            return;

        if (_connections.TryGetValue(connId, out var conn))
            conn.SendBinary(prefix, payload, deferFlush);
    }

    public void KickClient(int connId)
    {
        if (_connections.TryGetValue(connId, out var conn))
            conn.Close();
    }

    /// <summary>How long ago anything last arrived from a connection, a ping or a pong included. Null when it is gone.</summary>
    internal TimeSpan? SilentFor(int connId) =>
        _connections.TryGetValue(connId, out var conn) ? conn.SilentFor : null;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        try { _stopping.Cancel(); } catch { }
        SafeCloseSocket(_listener);

        if (_reactor != null)
        {
            _reactor.Stop();
        }
        else
        {
            foreach (var kvp in _connections)
                kvp.Value.Close();
        }
    }

    private async Task AcceptLoopAsync()
    {
        var token = _stopping.Token;
        while (!token.IsCancellationRequested)
        {
            Socket socket;
            try
            {
                socket = await _listener.AcceptAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }
            catch (SocketException)
            {
                if (token.IsCancellationRequested)
                    break;
                try { await Task.Delay(10, token).ConfigureAwait(false); }
                catch (OperationCanceledException) { break; }
                continue;
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"WebSocket accept error: {e.Message}");
                if (token.IsCancellationRequested)
                    break;
                continue;
            }

            try
            {
                socket.NoDelay = true;
            }
            catch
            {
                SafeCloseSocket(socket);
                continue;
            }

            _ = HandleConnectionAsync(socket);
        }
    }

    private async Task HandleConnectionAsync(Socket socket)
    {
        var stopToken = _stopping.Token;
        if (stopToken.IsCancellationRequested)
        {
            SafeCloseSocket(socket);
            return;
        }

        int fd = -1;
        if (_reactor != null)
        {
            try
            {
                var safeHandle = socket.SafeHandle;
                if (safeHandle.IsInvalid)
                {
                    SafeCloseSocket(socket);
                    return;
                }
                fd = (int)safeHandle.DangerousGetHandle();
                if (fd < 0)
                {
                    SafeCloseSocket(socket);
                    return;
                }
            }
            catch
            {
                SafeCloseSocket(socket);
                return;
            }
        }

        byte[] rxBuf;
        try
        {
            rxBuf = ArrayPool<byte>.Shared.Rent(InitialBufferSize);
        }
        catch
        {
            SafeCloseSocket(socket);
            return;
        }

        byte[]? fragBuf = null;
        CancellationTokenSource? handshakeCts = null;
        WsConnection? conn = null;
        int connId = 0;
        bool transferredToReactor = false;
        bool rxBufTransferred = false;

        try
        {
            CancellationToken handshakeToken;
            if (_handshakeTimeoutMs > 0)
            {
                handshakeCts = CancellationTokenSource.CreateLinkedTokenSource(stopToken);
                handshakeCts.CancelAfter(_handshakeTimeoutMs);
                handshakeToken = handshakeCts.Token;
            }
            else
            {
                handshakeToken = stopToken;
            }

            // 1. Read HTTP/1.1 WebSocket upgrade headers (bounded by MaxHandshakeBytes and handshakeToken)
            int headerEnd;
            int filled = 0;
            int searchFrom = 0;

            while (true)
            {
                if (filled >= 4 && !rxBuf.AsSpan(0, 4).SequenceEqual("GET "u8))
                    return;

                if (filled >= 4)
                {
                    int searchLen = Math.Min(filled, MaxHandshakeBytes) - searchFrom;
                    if (searchLen >= 4)
                    {
                        int rel = rxBuf.AsSpan(searchFrom, searchLen).IndexOf("\r\n\r\n"u8);
                        if (rel >= 0)
                        {
                            headerEnd = searchFrom + rel + 4;
                            break;
                        }
                    }

                    if (filled >= MaxHandshakeBytes)
                        return;

                    searchFrom = Math.Max(0, filled - 3);
                }

                if (filled == rxBuf.Length)
                    rxBuf = GrowBuffer(rxBuf, filled, Math.Max(rxBuf.Length * 2, MaxHandshakeBytes));

                int n = _reactor != null
                    ? await ReceiveHandshakeAsync(_reactor, fd, rxBuf, filled, handshakeToken).ConfigureAwait(false)
                    : await socket.ReceiveAsync(rxBuf.AsMemory(filled), SocketFlags.None, handshakeToken).ConfigureAwait(false);
                if (n == 0)
                    return;
                filled += n;
            }

            // 2. Build and send 101 Switching Protocols in a single write (preserving any pipelined bytes after \r\n\r\n)
            bool hasPipelined = filled > headerEnd;
            byte[]? rentedResp = null;
            try
            {
                byte[] respBuf;
                if (hasPipelined)
                {
                    rentedResp = ArrayPool<byte>.Shared.Rent(HandshakeResponseCapacity);
                    respBuf = rentedResp;
                }
                else
                {
                    respBuf = rxBuf;
                }

                if (!TryBuildHandshakeResponse(rxBuf.AsSpan(0, headerEnd), respBuf, out int respLen))
                    return;

                int sentTotal = 0;
                while (sentTotal < respLen)
                {
                    int s = _reactor != null
                        ? await SendHandshakeAsync(_reactor, fd, respBuf, sentTotal, respLen - sentTotal, handshakeToken).ConfigureAwait(false)
                        : await socket.SendAsync(respBuf.AsMemory(sentTotal, respLen - sentTotal), SocketFlags.None, handshakeToken).ConfigureAwait(false);
                    if (s <= 0)
                        return;
                    sentTotal += s;
                }
            }
            finally
            {
                if (rentedResp != null)
                    ArrayPool<byte>.Shared.Return(rentedResp);
            }

            // Clear handshake timeout immediately so connected peers have no idle receive timeout.
            handshakeCts?.Dispose();
            handshakeCts = null;

            if (stopToken.IsCancellationRequested)
                return;

            // 3. Reserve global connection id (0 = relay retired -> drop without invoking onDisconnect)
            connId = _reserveConnId();
            if (connId == 0)
                return;

            conn = new WsConnection(connId, socket, _maxQueuedBytes, _reactor, fd);
            _connections[connId] = conn;

            if (stopToken.IsCancellationRequested)
                return;

            _onConnect?.Invoke(connId);
            if (conn.IsClosed)
                return;

            if (_reactor != null)
            {
                // Transfer full ownership of conn, socket, pipelined bytes, and onDisconnect responsibility to the reactor.
                byte[]? pipelinedBuf = null;
                int pipelinedOffset = 0;
                int pipelinedLen = 0;
                if (hasPipelined)
                {
                    pipelinedBuf = rxBuf;
                    pipelinedOffset = headerEnd;
                    pipelinedLen = filled - headerEnd;
                    rxBufTransferred = true;
                }

                transferredToReactor = true;
                _reactor.RegisterConnection(conn, pipelinedBuf, pipelinedOffset, pipelinedLen);
                return;
            }

            // 4. Buffered sliding-window RFC 6455 RX loop (non-Linux / fallback path)
            int head = hasPipelined ? headerEnd : 0;
            int tail = hasPipelined ? filled : 0;
            int fragLen = 0;
            bool inFragment = false;

            while (!conn.IsClosed && !stopToken.IsCancellationRequested)
            {
                if (head < tail)
                {
                    if (!TryProcessBufferedFrames(conn, ref rxBuf, ref head, ref tail, ref fragBuf, ref fragLen, ref inFragment))
                        return;

                    if (conn.IsClosed)
                        return;
                }

                if (head == tail)
                {
                    head = 0;
                    tail = 0;
                }
                else if (head > 0)
                {
                    int remaining = tail - head;
                    Buffer.BlockCopy(rxBuf, head, rxBuf, 0, remaining);
                    head = 0;
                    tail = remaining;
                }

                int n = await socket.ReceiveAsync(rxBuf.AsMemory(tail), SocketFlags.None, stopToken)
                    .ConfigureAwait(false);
                if (n == 0)
                    return;
                conn.Heard();
                tail += n;
            }
        }
        catch (OperationCanceledException)
        {
            // Handshake timeout or server shutdown
        }
        catch (SocketException)
        {
            // Peer aborted/reset or local close
        }
        catch (ObjectDisposedException)
        {
            // Socket closed by KickClient, backpressure overflow, or Dispose
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"WebSocket connection {connId} error: {e.Message}");
        }
        finally
        {
            handshakeCts?.Dispose();

            if (fragBuf != null)
                ArrayPool<byte>.Shared.Return(fragBuf);

            if (!rxBufTransferred)
                ArrayPool<byte>.Shared.Return(rxBuf);

            if (!transferredToReactor)
            {
                if (conn != null)
                {
                    _connections.TryRemove(connId, out _);
                    if (_reactor != null)
                        conn.FinalizeReactorResources();
                    else
                        conn.Close();
                }
                else
                {
                    SafeCloseSocket(socket);
                }

                if (connId != 0)
                {
                    InvokeOnDisconnectSafe(connId);
                }
            }
        }
    }

    private static async ValueTask<int> ReceiveHandshakeAsync(
        LinuxEpollReactor reactor, int fd, byte[] buf, int offset, CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            nint n = LinuxNative.recv_ref(fd, ref buf[offset], (nuint)(buf.Length - offset), LinuxNative.MSG_DONTWAIT);
            if (n >= 0)
                return (int)n;

            int err = Marshal.GetLastPInvokeError();
            if (err == LinuxNative.EINTR)
                continue;
            if (err == LinuxNative.EAGAIN)
            {
                bool ready = await reactor.WaitHandshakeEventAsync(fd, LinuxNative.EPOLLIN, ct).ConfigureAwait(false);
                if (!ready)
                    return 0;
                continue;
            }

            return 0;
        }
    }

    private static async ValueTask<int> SendHandshakeAsync(
        LinuxEpollReactor reactor, int fd, byte[] buf, int offset, int count, CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            nint s = LinuxNative.send(fd, ref buf[offset], (nuint)count, LinuxNative.MSG_DONTWAIT | LinuxNative.MSG_NOSIGNAL);
            if (s >= 0)
                return (int)s;

            int err = Marshal.GetLastPInvokeError();
            if (err == LinuxNative.EINTR)
                continue;
            if (err == LinuxNative.EAGAIN)
            {
                bool ready = await reactor.WaitHandshakeEventAsync(fd, LinuxNative.EPOLLOUT, ct).ConfigureAwait(false);
                if (!ready)
                    return 0;
                continue;
            }

            return 0;
        }
    }

    private void InvokeOnDisconnectSafe(int connId)
    {
        try
        {
            _onDisconnect(connId);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"WebSocket disconnect callback error for {connId}: {e.Message}\n{e.StackTrace}");
        }
    }

    /// <summary>
    /// Reactor-thread RFC 6455 frame parser. Processes all complete frames in <c>buf[head..tail]</c>,
    /// updating <paramref name="head"/> past every consumed frame. When a trailing frame is incomplete,
    /// returns <c>true</c> with <paramref name="neededFrameLen"/> set to the full frame size (or 0 if header is incomplete).
    /// Returns <c>false</c> on protocol error, Close frame, or if the connection was closed by a callback.
    /// </summary>
    private bool TryProcessReactorFrames(
        WsConnection conn,
        byte[] buf,
        ref int head,
        int tail,
        out int neededFrameLen)
    {
        neededFrameLen = 0;

        while (head < tail)
        {
            int available = tail - head;
            if (available < 2)
                return true;

            byte b0 = buf[head];
            byte b1 = buf[head + 1];

            // Reject non-zero reserved bits (RSV1-3)
            if ((b0 & 0x70) != 0)
                return false;

            // RFC 6455 Section 5.1: all frames from client to server MUST be masked
            if ((b1 & 0x80) == 0)
                return false;

            bool fin = (b0 & 0x80) != 0;
            int opcode = b0 & 0x0F;
            int len7 = b1 & 0x7F;

            int headerLen;
            int payloadLen;

            if (len7 < 126)
            {
                headerLen = 6;
                payloadLen = len7;
            }
            else if (len7 == 126)
            {
                if (available < 4)
                    return true;
                headerLen = 8;
                payloadLen = (buf[head + 2] << 8) | buf[head + 3];
            }
            else // len7 == 127
            {
                if (available < 10)
                    return true;
                headerLen = 14;
                ulong len64 = BinaryPrimitives.ReadUInt64BigEndian(buf.AsSpan(head + 2, 8));
                if ((len64 & 0x8000_0000_0000_0000UL) != 0 || len64 > MaxPayloadSize)
                    return false;
                payloadLen = (int)len64;
            }

            if (payloadLen > MaxPayloadSize)
                return false;

            bool isControl = (opcode & 0x08) != 0;
            if (isControl)
            {
                // RFC 6455 Section 5.5: control frames cannot be fragmented and payload must be <= 125 bytes
                if (!fin || payloadLen > MaxControlPayloadSize)
                    return false;
                if (opcode != 0x8 && opcode != 0x9 && opcode != 0xA)
                    return false;
            }
            else
            {
                // Binary-only data protocol
                if (opcode == 0x2)
                {
                    if (conn._inFragment)
                        return false;
                }
                else if (opcode == 0x0)
                {
                    if (!conn._inFragment)
                        return false;
                    if (conn._fragLen + payloadLen > MaxPayloadSize)
                        return false;
                }
                else
                {
                    return false;
                }
            }

            int frameLen = headerLen + payloadLen;
            if (available < frameLen)
            {
                neededFrameLen = frameLen;
                return true;
            }

            int maskOffset = head + headerLen - 4;
            int payloadOffset = head + headerLen;
            head += frameLen;

            if (payloadLen > 0)
            {
                uint mask32 = Unsafe.ReadUnaligned<uint>(ref buf[maskOffset]);
                UnmaskInPlace(buf.AsSpan(payloadOffset, payloadLen), mask32);
            }

            switch (opcode)
            {
                case 0x2: // Binary
                    if (fin)
                    {
                        if (payloadLen > 0)
                            _onData(conn.ConnId, new ArraySegment<byte>(buf, payloadOffset, payloadLen));
                        if (conn.IsClosed)
                            return false;
                    }
                    else
                    {
                        conn._inFragment = true;
                        conn._fragLen = 0;
                        if (payloadLen > 0)
                        {
                            conn._fragBuf ??= ArrayPool<byte>.Shared.Rent(
                                Math.Min(MaxPayloadSize, Math.Max(InitialBufferSize, payloadLen)));
                            if (payloadLen > conn._fragBuf.Length)
                                conn._fragBuf = GrowBuffer(conn._fragBuf, 0, Math.Min(MaxPayloadSize, payloadLen));
                            Buffer.BlockCopy(buf, payloadOffset, conn._fragBuf, 0, payloadLen);
                            conn._fragLen = payloadLen;
                        }
                    }
                    break;

                case 0x0: // Continuation
                    if (payloadLen > 0)
                    {
                        int newLen = conn._fragLen + payloadLen;
                        if (conn._fragBuf == null)
                        {
                            conn._fragBuf = ArrayPool<byte>.Shared.Rent(
                                Math.Min(MaxPayloadSize, Math.Max(InitialBufferSize, newLen)));
                        }
                        else if (newLen > conn._fragBuf.Length)
                        {
                            int targetSize = Math.Min(MaxPayloadSize, Math.Max(conn._fragBuf.Length * 2, newLen));
                            conn._fragBuf = GrowBuffer(conn._fragBuf, conn._fragLen, targetSize);
                        }
                        Buffer.BlockCopy(buf, payloadOffset, conn._fragBuf, conn._fragLen, payloadLen);
                        conn._fragLen = newLen;
                    }

                    if (fin)
                    {
                        conn._inFragment = false;
                        int total = conn._fragLen;
                        conn._fragLen = 0;
                        byte[]? completedFrag = conn._fragBuf;
                        conn._fragBuf = null;
                        try
                        {
                            if (total > 0 && completedFrag != null)
                                _onData(conn.ConnId, new ArraySegment<byte>(completedFrag, 0, total));
                        }
                        finally
                        {
                            if (completedFrag != null)
                                ArrayPool<byte>.Shared.Return(completedFrag);
                        }
                        if (conn.IsClosed)
                            return false;
                    }
                    break;

                case 0x8: // Close
                    return false;

                case 0x9: // Ping
                    conn.SendPong(buf.AsSpan(payloadOffset, payloadLen));
                    if (conn.IsClosed)
                        return false;
                    break;

                case 0xA: // Pong
                    break;
            }
        }

        return true;
    }

    private bool TryProcessBufferedFrames(
        WsConnection conn,
        ref byte[] rxBuf,
        ref int head,
        ref int tail,
        ref byte[]? fragBuf,
        ref int fragLen,
        ref bool inFragment)
    {
        while (head < tail)
        {
            int available = tail - head;
            if (available < 2)
                return true;

            byte b0 = rxBuf[head];
            byte b1 = rxBuf[head + 1];

            // Reject non-zero reserved bits (RSV1-3)
            if ((b0 & 0x70) != 0)
                return false;

            // RFC 6455 Section 5.1: all frames from client to server MUST be masked
            if ((b1 & 0x80) == 0)
                return false;

            bool fin = (b0 & 0x80) != 0;
            int opcode = b0 & 0x0F;
            int len7 = b1 & 0x7F;

            int headerLen;
            int payloadLen;

            if (len7 < 126)
            {
                headerLen = 6;
                payloadLen = len7;
            }
            else if (len7 == 126)
            {
                if (available < 4)
                    return true;
                headerLen = 8;
                payloadLen = (rxBuf[head + 2] << 8) | rxBuf[head + 3];
            }
            else // len7 == 127
            {
                if (available < 10)
                    return true;
                headerLen = 14;
                ulong len64 = BinaryPrimitives.ReadUInt64BigEndian(rxBuf.AsSpan(head + 2, 8));
                if ((len64 & 0x8000_0000_0000_0000UL) != 0 || len64 > MaxPayloadSize)
                    return false;
                payloadLen = (int)len64;
            }

            if (payloadLen > MaxPayloadSize)
                return false;

            bool isControl = (opcode & 0x08) != 0;
            if (isControl)
            {
                // RFC 6455 Section 5.5: control frames cannot be fragmented and payload must be <= 125 bytes
                if (!fin || payloadLen > MaxControlPayloadSize)
                    return false;
                if (opcode != 0x8 && opcode != 0x9 && opcode != 0xA)
                    return false;
            }
            else
            {
                // Binary-only data protocol
                if (opcode == 0x2)
                {
                    if (inFragment)
                        return false;
                }
                else if (opcode == 0x0)
                {
                    if (!inFragment)
                        return false;
                    if (fragLen + payloadLen > MaxPayloadSize)
                        return false;
                }
                else
                {
                    return false;
                }
            }

            int frameLen = headerLen + payloadLen;
            if (available < frameLen)
            {
                if (head > 0)
                {
                    Buffer.BlockCopy(rxBuf, head, rxBuf, 0, available);
                    head = 0;
                    tail = available;
                }

                if (frameLen > rxBuf.Length)
                {
                    int targetSize = Math.Min(MaxFrameBytes, Math.Max(rxBuf.Length * 2, frameLen));
                    rxBuf = GrowBuffer(rxBuf, tail, targetSize);
                }

                return true;
            }

            int maskOffset = head + headerLen - 4;
            int payloadOffset = head + headerLen;
            head += frameLen;

            if (payloadLen > 0)
            {
                uint mask32 = Unsafe.ReadUnaligned<uint>(ref rxBuf[maskOffset]);
                UnmaskInPlace(rxBuf.AsSpan(payloadOffset, payloadLen), mask32);
            }

            switch (opcode)
            {
                case 0x2: // Binary
                    if (fin)
                    {
                        if (payloadLen > 0)
                            _onData(conn.ConnId, new ArraySegment<byte>(rxBuf, payloadOffset, payloadLen));
                        if (conn.IsClosed)
                            return false;
                    }
                    else
                    {
                        inFragment = true;
                        fragLen = 0;
                        if (payloadLen > 0)
                        {
                            fragBuf ??= ArrayPool<byte>.Shared.Rent(
                                Math.Min(MaxPayloadSize, Math.Max(InitialBufferSize, payloadLen)));
                            if (payloadLen > fragBuf.Length)
                                fragBuf = GrowBuffer(fragBuf, 0, Math.Min(MaxPayloadSize, payloadLen));
                            Buffer.BlockCopy(rxBuf, payloadOffset, fragBuf, 0, payloadLen);
                            fragLen = payloadLen;
                        }
                    }
                    break;

                case 0x0: // Continuation
                    if (payloadLen > 0)
                    {
                        int newLen = fragLen + payloadLen;
                        if (fragBuf == null)
                        {
                            fragBuf = ArrayPool<byte>.Shared.Rent(
                                Math.Min(MaxPayloadSize, Math.Max(InitialBufferSize, newLen)));
                        }
                        else if (newLen > fragBuf.Length)
                        {
                            int targetSize = Math.Min(MaxPayloadSize, Math.Max(fragBuf.Length * 2, newLen));
                            fragBuf = GrowBuffer(fragBuf, fragLen, targetSize);
                        }
                        Buffer.BlockCopy(rxBuf, payloadOffset, fragBuf, fragLen, payloadLen);
                        fragLen = newLen;
                    }

                    if (fin)
                    {
                        inFragment = false;
                        int total = fragLen;
                        fragLen = 0;
                        byte[]? completedFrag = fragBuf;
                        fragBuf = null;
                        try
                        {
                            if (total > 0 && completedFrag != null)
                                _onData(conn.ConnId, new ArraySegment<byte>(completedFrag, 0, total));
                        }
                        finally
                        {
                            if (completedFrag != null)
                                ArrayPool<byte>.Shared.Return(completedFrag);
                        }
                        if (conn.IsClosed)
                            return false;
                    }
                    break;

                case 0x8: // Close
                    return false;

                case 0x9: // Ping
                    conn.SendPong(rxBuf.AsSpan(payloadOffset, payloadLen));
                    if (conn.IsClosed)
                        return false;
                    break;

                case 0xA: // Pong
                    break;
            }
        }

        return true;
    }

    private static bool TryBuildHandshakeResponse(ReadOnlySpan<byte> request, Span<byte> responseDst, out int responseLen)
    {
        if (!TryExtractWebSocketKey(request, out var keySpan))
        {
            responseLen = 0;
            return false;
        }

        // Copy key onto stack BEFORE writing to responseDst (which may alias request when there are no pipelined bytes).
        Span<byte> keyAndGuid = stackalloc byte[keySpan.Length + 36];
        keySpan.CopyTo(keyAndGuid);
        "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"u8.CopyTo(keyAndGuid.Slice(keySpan.Length));

        Span<byte> sha1 = stackalloc byte[20];
        SHA1.HashData(keyAndGuid, sha1);

        ReadOnlySpan<byte> prefix =
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "u8;
        prefix.CopyTo(responseDst);
        int pos = prefix.Length;

        if (Base64.EncodeToUtf8(sha1, responseDst.Slice(pos), out _, out int base64Len) != OperationStatus.Done)
        {
            responseLen = 0;
            return false;
        }
        pos += base64Len;

        "\r\n\r\n"u8.CopyTo(responseDst.Slice(pos));
        responseLen = pos + 4;
        return true;
    }

    private static bool TryExtractWebSocketKey(ReadOnlySpan<byte> request, out ReadOnlySpan<byte> key)
    {
        key = default;

        if (request.Length < 4 || !request[..4].SequenceEqual("GET "u8))
            return false;

        int lineEnd = request.IndexOf("\r\n"u8);
        if (lineEnd < 0)
            return false;

        ReadOnlySpan<byte> remaining = request[(lineEnd + 2)..];
        while (remaining.Length > 0)
        {
            int nextEnd = remaining.IndexOf("\r\n"u8);
            if (nextEnd <= 0)
                break;

            ReadOnlySpan<byte> line = remaining[..nextEnd];
            remaining = remaining[(nextEnd + 2)..];

            int colon = line.IndexOf((byte)':');
            if (colon <= 0)
                continue;

            ReadOnlySpan<byte> name = line[..colon];
            if (EqualsAsciiIgnoreCase(name, "Sec-WebSocket-Key"u8))
            {
                ReadOnlySpan<byte> val = TrimAsciiWhitespace(line[(colon + 1)..]);
                if (val.IsEmpty || val.Length > 128)
                    return false;

                for (int i = 0; i < val.Length; i++)
                {
                    byte b = val[i];
                    if (b < 0x21 || b > 0x7E)
                        return false;
                }

                key = val;
                return true;
            }
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool EqualsAsciiIgnoreCase(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
    {
        if (a.Length != b.Length)
            return false;

        for (int i = 0; i < a.Length; i++)
        {
            byte ca = a[i];
            byte cb = b[i];
            if (ca == cb)
                continue;
            if ((uint)(ca - 'A') <= ('Z' - 'A')) ca = (byte)(ca | 0x20);
            if ((uint)(cb - 'A') <= ('Z' - 'A')) cb = (byte)(cb | 0x20);
            if (ca != cb)
                return false;
        }

        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ReadOnlySpan<byte> TrimAsciiWhitespace(ReadOnlySpan<byte> span)
    {
        int start = 0;
        int end = span.Length;
        while (start < end && (span[start] == (byte)' ' || span[start] == (byte)'\t'))
            start++;
        while (end > start && (span[end - 1] == (byte)' ' || span[end - 1] == (byte)'\t'))
            end--;
        return span[start..end];
    }

    /// <summary>
    /// Unmasks a WebSocket frame payload in-place using SIMD (AVX2/Vector256 -> SSE2/AdvSimd/Vector128 -> uint -> scalar tail).
    /// <paramref name="mask32"/> must be the 4 mask bytes read in raw memory order via <see cref="Unsafe.ReadUnaligned{T}(ref byte)"/>.
    /// </summary>
    internal static void UnmaskInPlace(Span<byte> payload, uint mask32)
    {
        int len = payload.Length;
        if (len == 0 || mask32 == 0)
            return;

        ref byte p = ref MemoryMarshal.GetReference(payload);
        int i = 0;

        if (Vector256.IsHardwareAccelerated && len >= 32)
        {
            Vector256<byte> maskVec = Vector256.Create(mask32).AsByte();
            int limit = len - 32;
            do
            {
                Vector256<byte> v = Vector256.LoadUnsafe(ref p, (nuint)i);
                Vector256.StoreUnsafe(v ^ maskVec, ref p, (nuint)i);
                i += 32;
            } while (i <= limit);
        }

        if (Vector128.IsHardwareAccelerated && len - i >= 16)
        {
            Vector128<byte> maskVec = Vector128.Create(mask32).AsByte();
            int limit = len - 16;
            do
            {
                Vector128<byte> v = Vector128.LoadUnsafe(ref p, (nuint)i);
                Vector128.StoreUnsafe(v ^ maskVec, ref p, (nuint)i);
                i += 16;
            } while (i <= limit);
        }

        while (len - i >= 4)
        {
            ref byte cur = ref Unsafe.Add(ref p, i);
            uint val = Unsafe.ReadUnaligned<uint>(ref cur);
            Unsafe.WriteUnaligned(ref cur, val ^ mask32);
            i += 4;
        }

        if (i < len)
        {
            uint m = BitConverter.IsLittleEndian ? mask32 : BinaryPrimitives.ReverseEndianness(mask32);
            while (i < len)
            {
                Unsafe.Add(ref p, i) ^= (byte)m;
                m >>= 8;
                i++;
            }
        }
    }

    private static byte[] GrowBuffer(byte[] current, int validBytes, int minSize)
    {
        byte[] bigger = ArrayPool<byte>.Shared.Rent(minSize);
        if (validBytes > 0)
            Buffer.BlockCopy(current, 0, bigger, 0, validBytes);
        ArrayPool<byte>.Shared.Return(current);
        return bigger;
    }

    private static void SafeCloseSocket(Socket socket)
    {
        try { socket.Shutdown(SocketShutdown.Both); } catch { }
        try { socket.Dispose(); } catch { }
    }

    [StructLayout(LayoutKind.Sequential, Pack = 1)]
    internal struct EpollEventX64
    {
        public uint Events;
        public ulong Data;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct EpollEventArm64
    {
        public uint Events;
        public uint Pad;
        public ulong Data;
    }

    private static class LinuxNative
    {
        public const int EPOLL_CLOEXEC = 0x80000;
        public const int EPOLL_CTL_ADD = 1;
        public const int EPOLL_CTL_DEL = 2;
        public const int EPOLL_CTL_MOD = 3;

        public const uint EPOLLIN = 0x001;
        public const uint EPOLLOUT = 0x004;
        public const uint EPOLLERR = 0x008;
        public const uint EPOLLHUP = 0x010;

        public const int EFD_NONBLOCK = 0x800;
        public const int EFD_CLOEXEC = 0x80000;

        public const int MSG_DONTWAIT = 0x40;
        public const int MSG_NOSIGNAL = 0x4000;

        public const int EINTR = 4;
        public const int EAGAIN = 11;

        [DllImport("libc", SetLastError = true)]
        public static extern int epoll_create1(int flags);

        [DllImport("libc", EntryPoint = "epoll_ctl", SetLastError = true)]
        public static extern int epoll_ctl_x64(int epfd, int op, int fd, ref EpollEventX64 ev);

        [DllImport("libc", EntryPoint = "epoll_ctl", SetLastError = true)]
        public static extern int epoll_ctl_arm64(int epfd, int op, int fd, ref EpollEventArm64 ev);

        [DllImport("libc", SetLastError = true)]
        public static extern int epoll_wait(int epfd, nint events, int maxevents, int timeout);

        [DllImport("libc", SetLastError = true)]
        public static extern int eventfd(uint initval, int flags);

        [DllImport("libc", SetLastError = true)]
        public static extern nint read(int fd, ref ulong buf, nuint count);

        [DllImport("libc", SetLastError = true)]
        public static extern nint write(int fd, ref ulong buf, nuint count);

        [DllImport("libc", SetLastError = true)]
        public static extern int close(int fd);

        [DllImport("libc", EntryPoint = "recv", SetLastError = true)]
        public static extern nint recv_ptr(int sockfd, nint buf, nuint len, int flags);

        [DllImport("libc", EntryPoint = "recv", SetLastError = true)]
        public static extern nint recv_ref(int sockfd, ref byte buf, nuint len, int flags);

        [DllImport("libc", SetLastError = true)]
        public static extern nint send(int sockfd, ref byte buf, nuint len, int flags);
    }

    /// <summary>
    /// Single-threaded Linux <c>epoll</c> reactor handling all authenticated WebSocket connections
    /// (plus non-blocking handshake waits so client sockets never register in .NET's SocketAsyncEngine).
    /// Sleeps with <c>timeout = -1</c> when idle (0.0% idle CPU) and coalesces small outbound frames
    /// up to <c>_flushMs</c> ms while flushing large frames (&gt;= 1400 bytes) immediately.
    /// </summary>
    private sealed class LinuxEpollReactor
    {
        private const ulong EventFdToken = 0UL;
        private const ulong HandshakeTokenMask = 0x8000_0000_0000_0000UL;
        private const int SharedRxBufSize = 64 * 1024 + MaxHeaderBytes;

        private enum FlushResult
        {
            Done,
            BlockedOnEpollOut,
            YieldMorePending,
            Closed
        }

        private readonly struct PendingRegistration(WsConnection conn, byte[]? pipelinedBuf, int pipelinedOffset, int pipelinedLen)
        {
            public readonly WsConnection Conn = conn;
            public readonly byte[]? PipelinedBuf = pipelinedBuf;
            public readonly int PipelinedOffset = pipelinedOffset;
            public readonly int PipelinedLen = pipelinedLen;
        }

        private sealed class HandshakeWaiter(LinuxEpollReactor reactor, ulong tokenId, int fd, uint events, CancellationToken ct)
        {
            public readonly LinuxEpollReactor Reactor = reactor;
            public readonly ulong TokenId = tokenId;
            public readonly int Fd = fd;
            public readonly uint Events = events;
            public readonly CancellationToken Token = ct;
            public readonly TaskCompletionSource<bool> Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public bool CancelRequested;

            public void RequestCancel() => Reactor.CancelHandshakeWait(this);
        }

        private readonly AsyncWebSocketServer _server;
        private readonly bool _isX64;
        private readonly int _flushMs;
        private readonly object _eventFdLock = new();
        private readonly Thread _thread;

        private readonly ConcurrentQueue<PendingRegistration> _pendingRegister = new();
        private readonly ConcurrentQueue<WsConnection> _pendingClose = new();
        private readonly ConcurrentQueue<WsConnection> _dirtyQueue = new();
        private readonly ConcurrentQueue<HandshakeWaiter> _pendingHandshakeAdd = new();
        private readonly ConcurrentQueue<HandshakeWaiter> _pendingHandshakeCancel = new();

        // Reactor-thread-only state (ZERO locks / ZERO contention!)
        private readonly Dictionary<int, WsConnection> _reactorConns = new();
        private readonly Dictionary<ulong, HandshakeWaiter> _handshakeWaiters = new();
        private readonly byte[] _sharedRxBuf;
        private readonly nint _sharedRxPtr;
        private List<WsConnection> _dirtyList = new(64);
        private List<WsConnection> _flushingList = new(64);
        private long _flushDeadlineTicks;

        private int _epfd;
        private int _eventFd;
        private int _wakePending;
        private int _exited;
        private int _reactorThreadId;
        private long _nextHandshakeId;

        public bool IsOnReactorThread => Environment.CurrentManagedThreadId == Volatile.Read(ref _reactorThreadId);

        private LinuxEpollReactor(AsyncWebSocketServer server, int epfd, int eventFd, bool isX64, int flushMs)
        {
            _server = server;
            _epfd = epfd;
            _eventFd = eventFd;
            _isX64 = isX64;
            _flushMs = flushMs;

            _sharedRxBuf = GC.AllocateArray<byte>(SharedRxBufSize, pinned: true);
            _sharedRxPtr = Marshal.UnsafeAddrOfPinnedArrayElement(_sharedRxBuf, 0);

            _thread = new Thread(RunLoop)
            {
                IsBackground = true,
                Name = "PurrLay-WsEpollReactor"
            };
        }

        public static LinuxEpollReactor? TryCreate(AsyncWebSocketServer server, int flushMs)
        {
            if (!OperatingSystem.IsLinux())
                return null;

            bool isX64;
            var arch = RuntimeInformation.ProcessArchitecture;
            if (arch == Architecture.X64)
            {
                if (Unsafe.SizeOf<EpollEventX64>() != 12)
                    return null;
                isX64 = true;
            }
            else if (arch == Architecture.Arm64)
            {
                if (Unsafe.SizeOf<EpollEventArm64>() != 16)
                    return null;
                isX64 = false;
            }
            else
            {
                return null;
            }

            int epfd = -1;
            int efd = -1;
            try
            {
                epfd = LinuxNative.epoll_create1(LinuxNative.EPOLL_CLOEXEC);
                if (epfd < 0)
                    return null;

                efd = LinuxNative.eventfd(0, LinuxNative.EFD_NONBLOCK | LinuxNative.EFD_CLOEXEC);
                if (efd < 0)
                {
                    LinuxNative.close(epfd);
                    return null;
                }

                int addRes;
                if (isX64)
                {
                    var ev = new EpollEventX64 { Events = LinuxNative.EPOLLIN, Data = EventFdToken };
                    addRes = LinuxNative.epoll_ctl_x64(epfd, LinuxNative.EPOLL_CTL_ADD, efd, ref ev);
                }
                else
                {
                    var ev = new EpollEventArm64 { Events = LinuxNative.EPOLLIN, Data = EventFdToken };
                    addRes = LinuxNative.epoll_ctl_arm64(epfd, LinuxNative.EPOLL_CTL_ADD, efd, ref ev);
                }

                if (addRes != 0)
                {
                    LinuxNative.close(efd);
                    LinuxNative.close(epfd);
                    return null;
                }

                var reactor = new LinuxEpollReactor(server, epfd, efd, isX64, flushMs);
                reactor._thread.Start();
                return reactor;
            }
            catch
            {
                if (efd >= 0) try { LinuxNative.close(efd); } catch { }
                if (epfd >= 0) try { LinuxNative.close(epfd); } catch { }
                return null;
            }
        }

        public async ValueTask<bool> WaitHandshakeEventAsync(int fd, uint events, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (Volatile.Read(ref _exited) != 0)
                return false;

            ulong id = HandshakeTokenMask | ((ulong)Interlocked.Increment(ref _nextHandshakeId) & 0x7FFF_FFFF_FFFF_FFFFUL);
            var waiter = new HandshakeWaiter(this, id, fd, events, ct);

            _pendingHandshakeAdd.Enqueue(waiter);
            using var reg = ct.Register(static state => ((HandshakeWaiter)state!).RequestCancel(), waiter);
            Wake();

            if (Volatile.Read(ref _exited) != 0)
                DrainHandshakeQueuesOnExit();

            return await waiter.Tcs.Task.ConfigureAwait(false);
        }

        private void CancelHandshakeWait(HandshakeWaiter waiter)
        {
            _pendingHandshakeCancel.Enqueue(waiter);
            Wake();
            if (Volatile.Read(ref _exited) != 0)
                DrainHandshakeQueuesOnExit();
        }

        public void RegisterConnection(WsConnection conn, byte[]? pipelinedBuf, int pipelinedOffset, int pipelinedLen)
        {
            _pendingRegister.Enqueue(new PendingRegistration(conn, pipelinedBuf, pipelinedOffset, pipelinedLen));
            Wake();

            if (Volatile.Read(ref _exited) != 0)
                DrainPendingRegistersOnExit();
        }

        public void RequestClose(WsConnection conn)
        {
            if (Interlocked.Exchange(ref conn._closeQueued, 1) != 0)
                return;

            _pendingClose.Enqueue(conn);
            if (!IsOnReactorThread)
                Wake();
        }

        public void EnqueueDirtyFromExternal(WsConnection conn)
        {
            _dirtyQueue.Enqueue(conn);
            Wake();
        }

        public void MarkDirtyOnReactorThread(WsConnection conn)
        {
            if (_reactorConns.TryGetValue(conn.ConnId, out var active) && ReferenceEquals(active, conn))
            {
                if (!conn._inDirtyList && !conn._epollOutArmed)
                {
                    conn._inDirtyList = true;
                    _dirtyList.Add(conn);
                }
            }
        }

        public void Wake()
        {
            if (Interlocked.Exchange(ref _wakePending, 1) != 0)
                return;

            lock (_eventFdLock)
            {
                if (_eventFd < 0)
                    return;

                ulong one = 1;
                while (LinuxNative.write(_eventFd, ref one, sizeof(ulong)) < 0)
                {
                    if (Marshal.GetLastPInvokeError() != LinuxNative.EINTR)
                        break;
                }
            }
        }

        public void Stop()
        {
            Wake();

            if (!IsOnReactorThread && _thread.IsAlive)
            {
                try { _thread.Join(TimeSpan.FromSeconds(5)); } catch { }
            }
        }

        private void RunLoop()
        {
            Volatile.Write(ref _reactorThreadId, Environment.CurrentManagedThreadId);

            EpollEventX64[]? eventsX64 = _isX64 ? GC.AllocateArray<EpollEventX64>(MaxEpollEvents, pinned: true) : null;
            EpollEventArm64[]? eventsArm64 = _isX64 ? null : GC.AllocateArray<EpollEventArm64>(MaxEpollEvents, pinned: true);
            nint eventsPtr = _isX64
                ? Marshal.UnsafeAddrOfPinnedArrayElement(eventsX64!, 0)
                : Marshal.UnsafeAddrOfPinnedArrayElement(eventsArm64!, 0);

            double ticksPerMs = Stopwatch.Frequency / 1000.0;
            long flushTicks = _flushMs > 0 ? Math.Max(1L, (long)Math.Round(_flushMs * ticksPerMs)) : 0;

            try
            {
                while (Volatile.Read(ref _server._disposed) == 0)
                {
                    int timeoutMs;
                    if (_dirtyList.Count == 0)
                    {
                        timeoutMs = -1; // 0.0% idle CPU
                    }
                    else if (_flushMs == 0)
                    {
                        timeoutMs = 0;
                    }
                    else
                    {
                        long now = Stopwatch.GetTimestamp();
                        long remainingTicks = _flushDeadlineTicks - now;
                        if (remainingTicks <= 0)
                        {
                            timeoutMs = 0;
                        }
                        else
                        {
                            timeoutMs = Math.Clamp((int)Math.Ceiling(remainingTicks / ticksPerMs), 1, _flushMs);
                        }
                    }

                    int nEvents = LinuxNative.epoll_wait(_epfd, eventsPtr, MaxEpollEvents, timeoutMs);
                    if (nEvents < 0)
                    {
                        int err = Marshal.GetLastPInvokeError();
                        if (err == LinuxNative.EINTR)
                            continue;
                        Console.Error.WriteLine($"WebSocket epoll_wait failed with errno {err}");
                        break;
                    }

                    bool wokeFromEventFd = false;
                    for (int i = 0; i < nEvents; i++)
                    {
                        uint evMask;
                        ulong data;
                        if (_isX64)
                        {
                            evMask = eventsX64![i].Events;
                            data = eventsX64[i].Data;
                        }
                        else
                        {
                            evMask = eventsArm64![i].Events;
                            data = eventsArm64[i].Data;
                        }

                        if (data == EventFdToken)
                        {
                            wokeFromEventFd = true;
                            continue;
                        }

                        if ((data & HandshakeTokenMask) != 0)
                        {
                            CompleteHandshakeWaiter(data);
                            continue;
                        }

                        int connId = (int)data;
                        if (!_reactorConns.TryGetValue(connId, out var conn))
                            continue;

                        if (conn.IsClosed)
                        {
                            CloseReactorConnection(conn);
                            continue;
                        }

                        if ((evMask & (LinuxNative.EPOLLERR | LinuxNative.EPOLLHUP)) != 0)
                        {
                            if ((evMask & LinuxNative.EPOLLIN) != 0)
                                HandleReadable(conn);

                            if (_reactorConns.ContainsKey(connId))
                                CloseReactorConnection(conn);
                            continue;
                        }

                        if ((evMask & LinuxNative.EPOLLIN) != 0)
                        {
                            HandleReadable(conn);
                            if (!_reactorConns.ContainsKey(connId))
                                continue;
                        }

                        if ((evMask & LinuxNative.EPOLLOUT) != 0)
                        {
                            var res = TryFlushTx(conn);
                            if (res == FlushResult.Closed)
                                CloseReactorConnection(conn);
                            else if (res == FlushResult.YieldMorePending && !conn._inDirtyList)
                            {
                                conn._inDirtyList = true;
                                _dirtyList.Add(conn);
                            }
                        }
                    }

                    if (wokeFromEventFd)
                        DrainEventFd();

                    if (Volatile.Read(ref _server._disposed) != 0)
                        break;

                    DrainPendingQueues();

                    if (Volatile.Read(ref _server._disposed) != 0)
                        break;

                    ProcessDirtyList(flushTicks);
                }
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"WebSocket epoll reactor fatal error: {e.Message}\n{e.StackTrace}");
            }
            finally
            {
                ShutdownReactor();
                GC.KeepAlive(eventsX64);
                GC.KeepAlive(eventsArm64);
                GC.KeepAlive(_sharedRxBuf);
            }
        }

        private void DrainEventFd()
        {
            ulong val = 0;
            while (true)
            {
                nint res = LinuxNative.read(_eventFd, ref val, sizeof(ulong));
                if (res >= 0)
                    break;
                if (Marshal.GetLastPInvokeError() == LinuxNative.EINTR)
                    continue;
                break;
            }

            // Clear _wakePending AFTER draining eventfd and BEFORE DrainPendingQueues().
            Interlocked.Exchange(ref _wakePending, 0);
        }

        private void CompleteHandshakeWaiter(ulong tokenId)
        {
            if (!_handshakeWaiters.Remove(tokenId, out var waiter))
                return;

            DeleteEpoll(waiter.Fd);
            waiter.Tcs.TrySetResult(true);
        }

        private static void CancelOrFailWaiter(HandshakeWaiter waiter)
        {
            if (waiter.Token.IsCancellationRequested)
                waiter.Tcs.TrySetCanceled(waiter.Token);
            else
                waiter.Tcs.TrySetResult(false);
        }

        private void DrainPendingQueues()
        {
            // 1. Handshake cancellations (must run before adds; sets CancelRequested if not added yet)
            while (_pendingHandshakeCancel.TryDequeue(out var cancelWaiter))
            {
                if (_handshakeWaiters.Remove(cancelWaiter.TokenId))
                {
                    DeleteEpoll(cancelWaiter.Fd);
                    CancelOrFailWaiter(cancelWaiter);
                }
                else
                {
                    cancelWaiter.CancelRequested = true;
                }
            }

            // 2. Handshake additions
            while (_pendingHandshakeAdd.TryDequeue(out var addWaiter))
            {
                if (addWaiter.CancelRequested || addWaiter.Token.IsCancellationRequested ||
                    Volatile.Read(ref _server._disposed) != 0)
                {
                    CancelOrFailWaiter(addWaiter);
                    continue;
                }

                _handshakeWaiters[addWaiter.TokenId] = addWaiter;
                if (!AddEpoll(addWaiter.Fd, addWaiter.TokenId, addWaiter.Events))
                {
                    _handshakeWaiters.Remove(addWaiter.TokenId);
                    addWaiter.Tcs.TrySetResult(false);
                }
            }

            // 3. New authenticated WebSocket connections
            while (_pendingRegister.TryDequeue(out var reg))
            {
                try
                {
                    var conn = reg.Conn;
                    if (conn.IsClosed || Volatile.Read(ref _server._disposed) != 0)
                    {
                        FinalizeUnregisteredConnection(conn);
                        continue;
                    }

                    _reactorConns[conn.ConnId] = conn;
                    if (!AddEpoll(conn.Fd, (ulong)(uint)conn.ConnId, LinuxNative.EPOLLIN))
                    {
                        CloseReactorConnection(conn, inEpoll: false);
                        continue;
                    }

                    if (reg.PipelinedBuf != null && reg.PipelinedLen > 0)
                    {
                        if (!ProcessPipelinedData(conn, reg.PipelinedBuf, reg.PipelinedOffset, reg.PipelinedLen))
                        {
                            CloseReactorConnection(conn);
                            continue;
                        }
                    }

                    if (conn.IsClosed)
                    {
                        CloseReactorConnection(conn);
                        continue;
                    }

                    if (conn.PendingBytes > 0)
                        MarkDirtyOnReactorThread(conn);
                }
                finally
                {
                    if (reg.PipelinedBuf != null)
                        ArrayPool<byte>.Shared.Return(reg.PipelinedBuf);
                }
            }

            // 4. Explicit closes (KickClient / TX queue overflow)
            while (_pendingClose.TryDequeue(out var closeConn))
            {
                if (_reactorConns.TryGetValue(closeConn.ConnId, out var active) && ReferenceEquals(active, closeConn))
                    CloseReactorConnection(closeConn);
            }

            // 5. External-thread dirty TX notifications
            while (_dirtyQueue.TryDequeue(out var dirtyConn))
            {
                if (_reactorConns.TryGetValue(dirtyConn.ConnId, out var active) && ReferenceEquals(active, dirtyConn))
                {
                    if (!dirtyConn._inDirtyList && !dirtyConn._epollOutArmed)
                    {
                        dirtyConn._inDirtyList = true;
                        _dirtyList.Add(dirtyConn);
                    }
                }
            }
        }

        private bool ProcessPipelinedData(WsConnection conn, byte[] buf, int offset, int length)
        {
            int head = offset;
            int tail = offset + length;
            int neededFrameLen;
            try
            {
                if (!_server.TryProcessReactorFrames(conn, buf, ref head, tail, out neededFrameLen))
                    return false;
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"WebSocket connection {conn.ConnId} error: {e.Message}");
                return false;
            }

            if (conn.IsClosed)
                return false;

            if (head < tail)
            {
                int remaining = tail - head;
                int targetSize = Math.Min(MaxFrameBytes, Math.Max(InitialBufferSize, Math.Max(neededFrameLen, remaining)));
                byte[] carryover = ArrayPool<byte>.Shared.Rent(targetSize);
                Buffer.BlockCopy(buf, head, carryover, 0, remaining);
                conn._partialRxBuf = carryover;
                conn._partialRxLen = remaining;
            }

            return true;
        }

        private void HandleReadable(WsConnection conn)
        {
            int fd = conn.Fd;
            int totalRead = 0;

            while (totalRead < MaxRxBytesPerTurn)
            {
                if (conn.IsClosed)
                {
                    CloseReactorConnection(conn);
                    return;
                }

                if (conn._partialRxBuf == null)
                {
                    nint n = LinuxNative.recv_ptr(fd, _sharedRxPtr, (nuint)_sharedRxBuf.Length, LinuxNative.MSG_DONTWAIT);
                    if (n > 0)
                    {
                        int count = (int)n;
                        conn.Heard();
                        totalRead += count;

                        int head = 0;
                        int neededFrameLen;
                        bool ok;
                        try
                        {
                            ok = _server.TryProcessReactorFrames(conn, _sharedRxBuf, ref head, count, out neededFrameLen);
                        }
                        catch (Exception e)
                        {
                            Console.Error.WriteLine($"WebSocket connection {conn.ConnId} error: {e.Message}");
                            CloseReactorConnection(conn);
                            return;
                        }

                        if (!ok || conn.IsClosed)
                        {
                            CloseReactorConnection(conn);
                            return;
                        }

                        if (head < count)
                        {
                            int remaining = count - head;
                            int targetSize = Math.Min(MaxFrameBytes, Math.Max(InitialBufferSize, Math.Max(neededFrameLen, remaining)));
                            byte[] carryover = ArrayPool<byte>.Shared.Rent(targetSize);
                            Buffer.BlockCopy(_sharedRxBuf, head, carryover, 0, remaining);
                            conn._partialRxBuf = carryover;
                            conn._partialRxLen = remaining;
                        }

                        // Level-triggered EPOLLIN: a short read means the kernel receive queue is drained right now,
                        // avoiding a redundant EAGAIN recv() syscall on every small packet.
                        if (count < _sharedRxBuf.Length)
                            return;
                    }
                    else if (n == 0)
                    {
                        CloseReactorConnection(conn);
                        return;
                    }
                    else
                    {
                        int err = Marshal.GetLastPInvokeError();
                        if (err == LinuxNative.EINTR)
                            continue;
                        if (err == LinuxNative.EAGAIN)
                            return;
                        CloseReactorConnection(conn);
                        return;
                    }
                }
                else
                {
                    byte[] pbuf = conn._partialRxBuf;
                    int plen = conn._partialRxLen;
                    if (plen >= pbuf.Length)
                    {
                        if (pbuf.Length >= MaxFrameBytes)
                        {
                            CloseReactorConnection(conn);
                            return;
                        }
                        pbuf = GrowBuffer(pbuf, plen, Math.Min(MaxFrameBytes, pbuf.Length * 2));
                        conn._partialRxBuf = pbuf;
                    }

                    int requested = pbuf.Length - plen;
                    nint n = LinuxNative.recv_ref(fd, ref pbuf[plen], (nuint)requested, LinuxNative.MSG_DONTWAIT);
                    if (n > 0)
                    {
                        int count = (int)n;
                        conn.Heard();
                        plen += count;
                        totalRead += count;

                        int head = 0;
                        int neededFrameLen;
                        bool ok;
                        try
                        {
                            ok = _server.TryProcessReactorFrames(conn, pbuf, ref head, plen, out neededFrameLen);
                        }
                        catch (Exception e)
                        {
                            Console.Error.WriteLine($"WebSocket connection {conn.ConnId} error: {e.Message}");
                            CloseReactorConnection(conn);
                            return;
                        }

                        if (!ok || conn.IsClosed)
                        {
                            CloseReactorConnection(conn);
                            return;
                        }

                        if (head == plen)
                        {
                            // Frame(s) complete — release carryover buffer back to ArrayPool immediately.
                            conn._partialRxBuf = null;
                            conn._partialRxLen = 0;
                            ArrayPool<byte>.Shared.Return(pbuf);
                        }
                        else
                        {
                            int remaining = plen - head;
                            if (head > 0)
                                Buffer.BlockCopy(pbuf, head, pbuf, 0, remaining);

                            if (neededFrameLen > pbuf.Length)
                            {
                                int targetSize = Math.Min(MaxFrameBytes, Math.Max(pbuf.Length * 2, neededFrameLen));
                                pbuf = GrowBuffer(pbuf, remaining, targetSize);
                                conn._partialRxBuf = pbuf;
                            }

                            conn._partialRxLen = remaining;
                        }

                        if (count < requested)
                            return;
                    }
                    else if (n == 0)
                    {
                        CloseReactorConnection(conn);
                        return;
                    }
                    else
                    {
                        int err = Marshal.GetLastPInvokeError();
                        if (err == LinuxNative.EINTR)
                            continue;
                        if (err == LinuxNative.EAGAIN)
                            return;
                        CloseReactorConnection(conn);
                        return;
                    }
                }
            }
        }

        private FlushResult TryFlushTx(WsConnection conn)
        {
            int fd = conn.Fd;
            int batches = 0;

            while (true)
            {
                if (conn._txOffset >= conn._sendingLen)
                {
                    byte[]? ret1 = null;
                    byte[]? ret2 = null;
                    bool closed = false;
                    bool hasData = false;

                    lock (conn._sendLock)
                    {
                        if (conn._closed)
                        {
                            closed = true;
                        }
                        else if (conn._pendingLen > 0)
                        {
                            if (batches >= MaxTxBatchesPerTurn)
                            {
                                // Yield for fairness; preserve mutual exclusion between EPOLLOUT and _dirtyList.
                                conn._sendingLen = 0;
                                Volatile.Write(ref conn._txOffset, 0);
                                return conn._epollOutArmed ? FlushResult.BlockedOnEpollOut : FlushResult.YieldMorePending;
                            }

                            (conn._pendingBuf, conn._sendingBuf) = (conn._sendingBuf, conn._pendingBuf);
                            conn._sendingLen = conn._pendingLen;
                            conn._pendingLen = 0;
                            Volatile.Write(ref conn._txOffset, 0);
                            conn._txBlocked = false;
                            conn._wakeSentForThreshold = false;
                            hasData = true;
                            batches++;
                        }
                        else
                        {
                            conn._sendingLen = 0;
                            Volatile.Write(ref conn._txOffset, 0);
                            conn._dirty = false;
                            conn._txBlocked = false;
                            conn._wakeSentForThreshold = false;
                            conn.ShrinkOversizedLocked(out ret1, out ret2);
                        }
                    }

                    if (ret1 != null) ArrayPool<byte>.Shared.Return(ret1);
                    if (ret2 != null) ArrayPool<byte>.Shared.Return(ret2);

                    if (closed)
                        return FlushResult.Closed;

                    if (!hasData)
                    {
                        if (conn._epollOutArmed)
                        {
                            if (!ModifyEpoll(fd, (ulong)(uint)conn.ConnId, LinuxNative.EPOLLIN))
                                return FlushResult.Closed;
                            conn._epollOutArmed = false;
                        }
                        return FlushResult.Done;
                    }
                }

                byte[] buf = conn._sendingBuf!;
                int len = conn._sendingLen;
                int offset = conn._txOffset;

                while (offset < len)
                {
                    nint sent = LinuxNative.send(fd, ref buf[offset], (nuint)(len - offset),
                        LinuxNative.MSG_DONTWAIT | LinuxNative.MSG_NOSIGNAL);

                    if (sent > 0)
                    {
                        offset += (int)sent;
                        Volatile.Write(ref conn._txOffset, offset);
                    }
                    else if (sent == 0)
                    {
                        return FlushResult.Closed;
                    }
                    else
                    {
                        int err = Marshal.GetLastPInvokeError();
                        if (err == LinuxNative.EINTR)
                            continue;
                        if (err == LinuxNative.EAGAIN)
                        {
                            conn._txBlocked = true;
                            if (!conn._epollOutArmed)
                            {
                                if (!ModifyEpoll(fd, (ulong)(uint)conn.ConnId, LinuxNative.EPOLLIN | LinuxNative.EPOLLOUT))
                                    return FlushResult.Closed;
                                conn._epollOutArmed = true;
                            }
                            return FlushResult.BlockedOnEpollOut;
                        }
                        return FlushResult.Closed;
                    }
                }
            }
        }

        private void ProcessDirtyList(long flushTicks)
        {
            if (_dirtyList.Count == 0)
            {
                _flushDeadlineTicks = 0;
                return;
            }

            if (_flushMs == 0)
            {
                int rounds = 0;
                while (_dirtyList.Count > 0 && rounds < 4)
                {
                    rounds++;
                    (_dirtyList, _flushingList) = (_flushingList, _dirtyList);
                    int count = _flushingList.Count;
                    for (int i = 0; i < count; i++)
                    {
                        var conn = _flushingList[i];
                        conn._inDirtyList = false;
                        if (!_reactorConns.ContainsKey(conn.ConnId))
                            continue;

                        var res = TryFlushTx(conn);
                        if (res == FlushResult.Closed)
                            CloseReactorConnection(conn);
                        else if (res == FlushResult.YieldMorePending && !conn._inDirtyList)
                        {
                            conn._inDirtyList = true;
                            _dirtyList.Add(conn);
                        }
                    }
                    _flushingList.Clear();
                }

                _flushDeadlineTicks = 0;
                return;
            }

            long now = Stopwatch.GetTimestamp();

            if (_flushDeadlineTicks != 0 && now >= _flushDeadlineTicks)
            {
                (_dirtyList, _flushingList) = (_flushingList, _dirtyList);
                _flushDeadlineTicks = 0;
                int count = _flushingList.Count;
                bool hasYielded = false;

                for (int i = 0; i < count; i++)
                {
                    var conn = _flushingList[i];
                    conn._inDirtyList = false;
                    if (!_reactorConns.ContainsKey(conn.ConnId))
                        continue;

                    var res = TryFlushTx(conn);
                    if (res == FlushResult.Closed)
                        CloseReactorConnection(conn);
                    else if (res == FlushResult.YieldMorePending && !conn._inDirtyList)
                    {
                        conn._inDirtyList = true;
                        _dirtyList.Add(conn);
                        hasYielded = true;
                    }
                }
                _flushingList.Clear();

                if (_dirtyList.Count > 0)
                    _flushDeadlineTicks = hasYielded ? now : (now + flushTicks);
                return;
            }

            // Deadline not yet reached (or not yet armed): immediately flush large/burst connections (>= 1400 B) or closed ones.
            (_dirtyList, _flushingList) = (_flushingList, _dirtyList);
            int pendingCount = _flushingList.Count;
            bool yielded = false;

            for (int i = 0; i < pendingCount; i++)
            {
                var conn = _flushingList[i];
                conn._inDirtyList = false;
                if (!_reactorConns.ContainsKey(conn.ConnId))
                    continue;

                if (conn.IsClosed)
                {
                    CloseReactorConnection(conn);
                    continue;
                }

                if (conn.PendingBytes >= ImmediateFlushThresholdBytes)
                {
                    var res = TryFlushTx(conn);
                    if (res == FlushResult.Closed)
                        CloseReactorConnection(conn);
                    else if (res == FlushResult.YieldMorePending && !conn._inDirtyList)
                    {
                        conn._inDirtyList = true;
                        _dirtyList.Add(conn);
                        yielded = true;
                    }
                    continue;
                }

                if (!conn._inDirtyList)
                {
                    conn._inDirtyList = true;
                    _dirtyList.Add(conn);
                }
            }
            _flushingList.Clear();

            if (_dirtyList.Count == 0)
            {
                _flushDeadlineTicks = 0;
            }
            else if (yielded)
            {
                _flushDeadlineTicks = now;
            }
            else if (_flushDeadlineTicks == 0)
            {
                _flushDeadlineTicks = now + flushTicks;
            }
        }

        private void CloseReactorConnection(WsConnection conn, bool inEpoll = true)
        {
            if (!_reactorConns.Remove(conn.ConnId))
                return;

            // Remove from epoll BEFORE closing Socket so the OS never reuses fd while registered!
            if (inEpoll && _epfd >= 0)
                DeleteEpoll(conn.Fd);

            _server._connections.TryRemove(conn.ConnId, out _);
            conn.FinalizeReactorResources();
            _server.InvokeOnDisconnectSafe(conn.ConnId);
        }

        private void FinalizeUnregisteredConnection(WsConnection conn)
        {
            _server._connections.TryRemove(conn.ConnId, out _);
            conn.FinalizeReactorResources();
            _server.InvokeOnDisconnectSafe(conn.ConnId);
        }

        private void ShutdownReactor()
        {
            // 1. Close every registered connection cleanly (EPOLL_CTL_DEL -> dispose Socket -> _onDisconnect once)
            if (_reactorConns.Count > 0)
            {
                var remaining = new List<WsConnection>(_reactorConns.Values);
                for (int i = 0; i < remaining.Count; i++)
                    CloseReactorConnection(remaining[i]);
            }

            // 2. Remove & cancel all active handshake waiters BEFORE closing _epfd
            if (_handshakeWaiters.Count > 0)
            {
                foreach (var waiter in _handshakeWaiters.Values)
                {
                    if (_epfd >= 0)
                        DeleteEpoll(waiter.Fd);
                    CancelOrFailWaiter(waiter);
                }
                _handshakeWaiters.Clear();
            }

            _dirtyList.Clear();
            _flushingList.Clear();

            // 3. Close epoll fd and eventfd (under _eventFdLock so concurrent Wake() never writes to a reused fd)
            int epfd = _epfd;
            _epfd = -1;
            if (epfd >= 0)
                try { LinuxNative.close(epfd); } catch { }

            lock (_eventFdLock)
            {
                if (_eventFd >= 0)
                {
                    try { LinuxNative.close(_eventFd); } catch { }
                    _eventFd = -1;
                }
            }

            // 4. Signal exit and drain any late cross-thread submissions
            Interlocked.Exchange(ref _exited, 1);
            DrainHandshakeQueuesOnExit();
            DrainPendingRegistersOnExit();
            while (_pendingClose.TryDequeue(out _)) { }
            while (_dirtyQueue.TryDequeue(out _)) { }
        }

        private void DrainHandshakeQueuesOnExit()
        {
            while (_pendingHandshakeAdd.TryDequeue(out var addWaiter))
                CancelOrFailWaiter(addWaiter);
            while (_pendingHandshakeCancel.TryDequeue(out var cancelWaiter))
                CancelOrFailWaiter(cancelWaiter);
        }

        private void DrainPendingRegistersOnExit()
        {
            while (_pendingRegister.TryDequeue(out var reg))
            {
                if (reg.PipelinedBuf != null)
                    ArrayPool<byte>.Shared.Return(reg.PipelinedBuf);
                FinalizeUnregisteredConnection(reg.Conn);
            }
        }

        private bool AddEpoll(int fd, ulong data, uint events)
        {
            int res;
            if (_isX64)
            {
                var ev = new EpollEventX64 { Events = events, Data = data };
                res = LinuxNative.epoll_ctl_x64(_epfd, LinuxNative.EPOLL_CTL_ADD, fd, ref ev);
            }
            else
            {
                var ev = new EpollEventArm64 { Events = events, Data = data };
                res = LinuxNative.epoll_ctl_arm64(_epfd, LinuxNative.EPOLL_CTL_ADD, fd, ref ev);
            }
            return res == 0;
        }

        private bool ModifyEpoll(int fd, ulong data, uint events)
        {
            int res;
            if (_isX64)
            {
                var ev = new EpollEventX64 { Events = events, Data = data };
                res = LinuxNative.epoll_ctl_x64(_epfd, LinuxNative.EPOLL_CTL_MOD, fd, ref ev);
            }
            else
            {
                var ev = new EpollEventArm64 { Events = events, Data = data };
                res = LinuxNative.epoll_ctl_arm64(_epfd, LinuxNative.EPOLL_CTL_MOD, fd, ref ev);
            }
            return res == 0;
        }

        private void DeleteEpoll(int fd)
        {
            if (_isX64)
            {
                EpollEventX64 ev = default;
                _ = LinuxNative.epoll_ctl_x64(_epfd, LinuxNative.EPOLL_CTL_DEL, fd, ref ev);
            }
            else
            {
                EpollEventArm64 ev = default;
                _ = LinuxNative.epoll_ctl_arm64(_epfd, LinuxNative.EPOLL_CTL_DEL, fd, ref ev);
            }
        }
    }

    private sealed class WsConnection : IThreadPoolWorkItem
    {
        public readonly int ConnId;
        public readonly Socket Socket;
        internal readonly int Fd;

        private readonly long _maxQueuedBytes;
        private readonly LinuxEpollReactor? _reactor;
        internal readonly object _sendLock = new();

        internal byte[]? _pendingBuf;
        internal int _pendingLen;
        internal byte[]? _sendingBuf;
        internal int _sendingLen;
        private bool _sending;
        internal volatile bool _closed;

        // Reactor TX state
        internal int _txOffset;
        internal bool _dirty;
        internal bool _wakeSentForThreshold;
        internal volatile bool _txBlocked;
        internal int _closeQueued;
        private int _finalized;

        // Reactor-thread-only RX/event state (never touched outside reactor thread)
        internal byte[]? _partialRxBuf;
        internal int _partialRxLen;
        internal byte[]? _fragBuf;
        internal int _fragLen;
        internal bool _inFragment;
        internal bool _epollOutArmed;
        internal bool _inDirtyList;

        private long _heardAt = Environment.TickCount64;

        public bool IsClosed => _closed;
        internal int PendingBytes => Volatile.Read(ref _pendingLen);

        /// <summary>Something arrived: called for every read, whatever it holds.</summary>
        internal void Heard() => Volatile.Write(ref _heardAt, Environment.TickCount64);
        internal TimeSpan SilentFor => TimeSpan.FromMilliseconds(Environment.TickCount64 - Volatile.Read(ref _heardAt));

        public WsConnection(int connId, Socket socket, long maxQueuedBytes, LinuxEpollReactor? reactor = null, int fd = -1)
        {
            ConnId = connId;
            Socket = socket;
            Fd = fd;
            _maxQueuedBytes = maxQueuedBytes;
            _reactor = reactor;

            byte[] pending = ArrayPool<byte>.Shared.Rent(InitialBufferSize);
            try
            {
                _sendingBuf = ArrayPool<byte>.Shared.Rent(InitialBufferSize);
                _pendingBuf = pending;
            }
            catch
            {
                ArrayPool<byte>.Shared.Return(pending);
                throw;
            }
        }

        public void SendBinary(ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload, bool deferFlush = false)
        {
            if (prefix.IsEmpty && payload.IsEmpty)
                return;
            SendFrame(0x82, prefix, payload, deferFlush);
        }

        public void SendPong(ReadOnlySpan<byte> payload)
            => SendFrame(0x8A, ReadOnlySpan<byte>.Empty, payload, deferFlush: false);

        private void SendFrame(byte firstByte, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload, bool deferFlush)
        {
            if (_reactor != null)
            {
                SendFrameReactor(firstByte, prefix, payload);
                return;
            }

            SendFrameAsync(firstByte, prefix, payload, deferFlush);
        }

        private void WriteFrameToPendingLocked(
            byte firstByte, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload, int payloadLen, int frameLen)
        {
            byte[] pending = _pendingBuf!;
            int needed = _pendingLen + frameLen;
            if (needed > pending.Length)
            {
                pending = GrowBuffer(pending, _pendingLen, Math.Max(pending.Length * 2, needed));
                _pendingBuf = pending;
            }

            int pos = _pendingLen;
            pending[pos++] = firstByte;
            if (payloadLen <= 125)
            {
                pending[pos++] = (byte)payloadLen;
            }
            else if (payloadLen <= ushort.MaxValue)
            {
                pending[pos++] = 126;
                pending[pos++] = (byte)(payloadLen >> 8);
                pending[pos++] = (byte)payloadLen;
            }
            else
            {
                pending[pos++] = 127;
                BinaryPrimitives.WriteUInt64BigEndian(pending.AsSpan(pos, 8), (ulong)payloadLen);
                pos += 8;
            }

            if (!prefix.IsEmpty)
            {
                prefix.CopyTo(pending.AsSpan(pos));
                pos += prefix.Length;
            }

            if (!payload.IsEmpty)
            {
                payload.CopyTo(pending.AsSpan(pos));
                pos += payload.Length;
            }

            _pendingLen = pos;
        }

        private void SendFrameReactor(byte firstByte, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload)
        {
            int payloadLen = prefix.Length + payload.Length;
            int headerLen = payloadLen <= 125 ? 2 : (payloadLen <= ushort.MaxValue ? 4 : 10);
            int frameLen = headerLen + payloadLen;

            bool overflowClose = false;
            bool becameDirty = false;
            bool wakeForThreshold = false;

            lock (_sendLock)
            {
                if (_closed)
                    return;

                long inFlight = Math.Max(0, _sendingLen - Volatile.Read(ref _txOffset));
                long projected = (long)_pendingLen + inFlight + frameLen;
                if (projected > _maxQueuedBytes && (_pendingLen > 0 || inFlight > 0 || payloadLen > MaxPayloadSize))
                {
                    overflowClose = true;
                    _closed = true;
                }
                else
                {
                    WriteFrameToPendingLocked(firstByte, prefix, payload, payloadLen, frameLen);

                    if (!_dirty)
                    {
                        _dirty = true;
                        becameDirty = true;
                    }
                    else if (!_txBlocked && !_wakeSentForThreshold && _pendingLen >= ImmediateFlushThresholdBytes)
                    {
                        _wakeSentForThreshold = true;
                        wakeForThreshold = true;
                    }
                }
            }

            if (overflowClose)
            {
                _reactor!.RequestClose(this);
                return;
            }

            if (becameDirty)
            {
                if (_reactor!.IsOnReactorThread)
                    _reactor.MarkDirtyOnReactorThread(this);
                else
                    _reactor.EnqueueDirtyFromExternal(this);
            }
            else if (wakeForThreshold && !_reactor!.IsOnReactorThread)
            {
                _reactor.Wake();
            }
        }

        private void SendFrameAsync(byte firstByte, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> payload, bool deferFlush)
        {
            int payloadLen = prefix.Length + payload.Length;
            int headerLen = payloadLen <= 125 ? 2 : (payloadLen <= ushort.MaxValue ? 4 : 10);
            int frameLen = headerLen + payloadLen;

            byte[]? bufToSend = null;
            int lenToSend = 0;
            bool overflowClose = false;

            lock (_sendLock)
            {
                if (_closed)
                    return;

                long projected = (long)_pendingLen + _sendingLen + frameLen;
                if (projected > _maxQueuedBytes && (_pendingLen > 0 || _sendingLen > 0 || payloadLen > MaxPayloadSize))
                {
                    overflowClose = true;
                }
                else
                {
                    WriteFrameToPendingLocked(firstByte, prefix, payload, payloadLen, frameLen);

                    if (!_sending)
                    {
                        byte[] pending = _pendingBuf!;
                        _pendingBuf = _sendingBuf;
                        _sendingBuf = pending;
                        _sendingLen = _pendingLen;
                        _pendingLen = 0;
                        _sending = true;

                        bufToSend = pending;
                        lenToSend = _sendingLen;
                    }
                }
            }

            if (overflowClose)
            {
                Close();
                return;
            }

            if (bufToSend != null)
            {
                if (deferFlush)
                    ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                else
                    FlushSending(bufToSend, lenToSend);
            }
        }

        void IThreadPoolWorkItem.Execute() => FlushSending(_sendingBuf!, _sendingLen);

        private void FlushSending(byte[] buf, int len)
        {
            int syncBatches = 0;

            while (true)
            {
                int offset = 0;
                while (offset < len)
                {
                    ValueTask<int> vt;
                    try
                    {
                        vt = Socket.SendAsync(buf.AsMemory(offset, len - offset), SocketFlags.None);
                    }
                    catch
                    {
                        AbortFromSender();
                        return;
                    }

                    if (vt.IsCompletedSuccessfully)
                    {
                        int sent;
                        try
                        {
                            sent = vt.Result;
                        }
                        catch
                        {
                            AbortFromSender();
                            return;
                        }

                        if (sent <= 0)
                        {
                            AbortFromSender();
                            return;
                        }

                        offset += sent;
                    }
                    else if (vt.IsCompleted)
                    {
                        // Faulted or canceled synchronously — observe to recycle IValueTaskSource cleanly.
                        try { _ = vt.GetAwaiter().GetResult(); } catch { }
                        AbortFromSender();
                        return;
                    }
                    else
                    {
                        _ = FinishSendAsync(vt, buf, offset, len);
                        return;
                    }
                }

                byte[]? ret1 = null;
                byte[]? ret2 = null;
                bool shouldContinue = false;

                lock (_sendLock)
                {
                    if (_closed)
                    {
                        _sending = false;
                        _sendingLen = 0;
                        _pendingLen = 0;
                        ret1 = _pendingBuf;
                        ret2 = _sendingBuf;
                        _pendingBuf = null;
                        _sendingBuf = null;
                    }
                    else if (_pendingLen > 0)
                    {
                        (_pendingBuf, _sendingBuf) = (_sendingBuf, _pendingBuf);
                        _sendingLen = _pendingLen;
                        _pendingLen = 0;
                        buf = _sendingBuf!;
                        len = _sendingLen;
                        shouldContinue = true;
                    }
                    else
                    {
                        _sending = false;
                        _sendingLen = 0;
                        ShrinkOversizedLocked(out ret1, out ret2);
                    }
                }

                if (ret1 != null) ArrayPool<byte>.Shared.Return(ret1);
                if (ret2 != null) ArrayPool<byte>.Shared.Return(ret2);

                if (!shouldContinue)
                    return;

                if (++syncBatches >= MaxSyncFlushBatches)
                {
                    byte[] nextBuf = buf;
                    int nextLen = len;
                    _ = Task.Run(() => FlushSending(nextBuf, nextLen));
                    return;
                }
            }
        }

        private async Task FinishSendAsync(ValueTask<int> pending, byte[] buf, int offset, int len)
        {
            try
            {
                int sent = await pending.ConfigureAwait(false);
                if (sent <= 0)
                {
                    AbortFromSender();
                    return;
                }

                offset += sent;

                while (true)
                {
                    while (offset < len)
                    {
                        sent = await Socket.SendAsync(buf.AsMemory(offset, len - offset), SocketFlags.None)
                            .ConfigureAwait(false);
                        if (sent <= 0)
                        {
                            AbortFromSender();
                            return;
                        }
                        offset += sent;
                    }

                    byte[]? ret1 = null;
                    byte[]? ret2 = null;
                    bool shouldContinue = false;

                    lock (_sendLock)
                    {
                        if (_closed)
                        {
                            _sending = false;
                            _sendingLen = 0;
                            _pendingLen = 0;
                            ret1 = _pendingBuf;
                            ret2 = _sendingBuf;
                            _pendingBuf = null;
                            _sendingBuf = null;
                        }
                        else if (_pendingLen > 0)
                        {
                            (_pendingBuf, _sendingBuf) = (_sendingBuf, _pendingBuf);
                            _sendingLen = _pendingLen;
                            _pendingLen = 0;
                            buf = _sendingBuf!;
                            len = _sendingLen;
                            offset = 0;
                            shouldContinue = true;
                        }
                        else
                        {
                            _sending = false;
                            _sendingLen = 0;
                            ShrinkOversizedLocked(out ret1, out ret2);
                        }
                    }

                    if (ret1 != null) ArrayPool<byte>.Shared.Return(ret1);
                    if (ret2 != null) ArrayPool<byte>.Shared.Return(ret2);

                    if (!shouldContinue)
                        return;
                }
            }
            catch
            {
                AbortFromSender();
            }
        }

        internal void ShrinkOversizedLocked(out byte[]? ret1, out byte[]? ret2)
        {
            ret1 = null;
            ret2 = null;
            if (_pendingBuf != null && _pendingBuf.Length > TxShrinkThreshold)
            {
                var small = ArrayPool<byte>.Shared.Rent(InitialBufferSize);
                ret1 = _pendingBuf;
                _pendingBuf = small;
            }
            if (_sendingBuf != null && _sendingBuf.Length > TxShrinkThreshold)
            {
                var small = ArrayPool<byte>.Shared.Rent(InitialBufferSize);
                ret2 = _sendingBuf;
                _sendingBuf = small;
            }
        }

        private void AbortFromSender()
        {
            byte[]? ret1;
            byte[]? ret2;
            bool shouldCloseSocket;

            lock (_sendLock)
            {
                shouldCloseSocket = !_closed;
                _closed = true;
                _sending = false;
                _sendingLen = 0;
                _pendingLen = 0;
                ret1 = _pendingBuf;
                ret2 = _sendingBuf;
                _pendingBuf = null;
                _sendingBuf = null;
            }

            if (shouldCloseSocket)
                SafeCloseSocket(Socket);

            if (ret1 != null) ArrayPool<byte>.Shared.Return(ret1);
            if (ret2 != null) ArrayPool<byte>.Shared.Return(ret2);
        }

        public void Close()
        {
            if (_reactor != null)
            {
                lock (_sendLock)
                {
                    _closed = true;
                }
                _reactor.RequestClose(this);
                return;
            }

            byte[]? ret1 = null;
            byte[]? ret2 = null;
            bool shouldCloseSocket;

            lock (_sendLock)
            {
                shouldCloseSocket = !_closed;
                _closed = true;
                if (!_sending)
                {
                    ret1 = _pendingBuf;
                    ret2 = _sendingBuf;
                    _pendingBuf = null;
                    _sendingBuf = null;
                    _pendingLen = 0;
                    _sendingLen = 0;
                }
            }

            if (shouldCloseSocket)
                SafeCloseSocket(Socket);

            if (ret1 != null) ArrayPool<byte>.Shared.Return(ret1);
            if (ret2 != null) ArrayPool<byte>.Shared.Return(ret2);
        }

        internal void FinalizeReactorResources()
        {
            if (Interlocked.Exchange(ref _finalized, 1) != 0)
                return;

            byte[]? retPending;
            byte[]? retSending;
            lock (_sendLock)
            {
                _closed = true;
                _pendingLen = 0;
                _sendingLen = 0;
                Volatile.Write(ref _txOffset, 0);
                _dirty = false;
                retPending = _pendingBuf;
                retSending = _sendingBuf;
                _pendingBuf = null;
                _sendingBuf = null;
            }

            byte[]? retPartial = _partialRxBuf;
            byte[]? retFrag = _fragBuf;
            _partialRxBuf = null;
            _partialRxLen = 0;
            _fragBuf = null;
            _fragLen = 0;
            _inFragment = false;

            SafeCloseSocket(Socket);

            if (retPending != null) ArrayPool<byte>.Shared.Return(retPending);
            if (retSending != null) ArrayPool<byte>.Shared.Return(retSending);
            if (retPartial != null) ArrayPool<byte>.Shared.Return(retPartial);
            if (retFrag != null) ArrayPool<byte>.Shared.Return(retFrag);
        }
    }
}
