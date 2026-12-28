namespace PurrLay;

public class WebSockets : IDisposable
{
    private readonly AsyncWebSocketServer _server;
    private int _disposed;

    public int port => _server.BoundPort;
    internal bool IsReady => Volatile.Read(ref _disposed) == 0 && _server.IsActive;

    public WebSockets(int port)
    {
        _server = new AsyncWebSocketServer(
            port: port,
            reserveConnId: static () => Transport.ReserveConnId(false),
            onData: OnServerReceivedData,
            onDisconnect: OnClientDisconnectedFromServer);
    }

    public void KickClient(int connId)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;
        _server.KickClient(connId);
    }

    /// <summary>How long ago anything last arrived from a connection. Null when it is gone.</summary>
    internal TimeSpan? SilentFor(int connId) => _server.SilentFor(connId);

    public void SendOne(int connId, ReadOnlySpan<byte> segment)
    {
        if (segment.IsEmpty)
        {
            Console.Error.WriteLine($"Trying to send empty segment?\n{Environment.StackTrace}");
            return;
        }

        if (Volatile.Read(ref _disposed) != 0)
            return;

        _server.SendOne(connId, ReadOnlySpan<byte>.Empty, segment);
    }

    public void SendOne(int connId, ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> segment)
    {
        if (prefix.IsEmpty && segment.IsEmpty)
        {
            Console.Error.WriteLine($"Trying to send empty segment?\n{Environment.StackTrace}");
            return;
        }

        if (Volatile.Read(ref _disposed) != 0)
            return;

        _server.SendOne(connId, prefix, segment);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _server.Dispose();
    }

    private static void OnServerReceivedData(int connId, ArraySegment<byte> data)
    {
        try
        {
            Transport.OnServerReceivedData(new PlayerInfo(connId, false), data);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"Error handling data: {e.Message}\n{e.StackTrace}");
        }
    }

    private static void OnClientDisconnectedFromServer(int connId)
    {
        try
        {
            Transport.OnClientLeft(new PlayerInfo(connId, false));
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"Error handling disconnect: {e.Message}\n{e.StackTrace}");
        }
    }
}
