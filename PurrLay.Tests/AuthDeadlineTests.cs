using System.Text;
using Xunit;

namespace PurrLay.Tests;

/// <summary>
/// A connection that never authenticates (or keeps failing to) used to stay open forever: it held a socket, a
/// thread for WebSockets, and kept a draining relay generation from retiring. It now gets `AUTH_TIMEOUT_SECONDS`.
/// </summary>
public sealed class AuthDeadlineTests : IDisposable
{
    readonly IUdpServer? _original = HTTPRestAPI.udpServerV1;
    readonly RoomTestHost.RecordingUdpServer _udp = new();
    readonly UdpServerCallbacks _callbacks = HTTPRestAPI.CreateCallbacks(1);
    readonly List<PlayerInfo> _players = new();

    public AuthDeadlineTests() => HTTPRestAPI.udpServerV1 = _udp;

    public void Dispose()
    {
        foreach (var player in _players) _callbacks.OnClientLeft(player);
        HTTPRestAPI.udpServerV1 = _original;
    }

    PlayerInfo Connect()
    {
        var player = new PlayerInfo(_callbacks.ReserveConnId(true), true);
        _players.Add(player);
        return player;
    }

    [Fact]
    public void ConnectionsThatNeverAuthenticateAreDisconnectedAfterTheDeadline()
    {
        var silent = Connect();
        var failing = Connect();
        var pipe = Connect();
        _callbacks.OnDataReceived(failing, Encoding.UTF8.GetBytes("{\"roomName\":\"no-such-room\",\"clientSecret\":\"x\"}"));
        _callbacks.OnDataReceived(pipe, Encoding.UTF8.GetBytes("{\"pipe\":true}"));

        Assert.Empty(Transport.KickUnauthenticated(DateTime.UtcNow));
        // 60 s by default, not 20: a browser's WebRTC connection is counted from the gateway's bridge, before ICE,
        // DTLS and the data channels (up to the gateway's own 20 s), and signs in only after that. On a lossy link
        // (40% loss, 400 ms) successful setups took up to ~23 s.
        Assert.Empty(Transport.KickUnauthenticated(DateTime.UtcNow.AddSeconds(59)));

        var kicked = Transport.KickUnauthenticated(DateTime.UtcNow.AddSeconds(61));

        Assert.Equal(new[] { failing.connId, silent.connId }.Order(), kicked.Order());
        Assert.Equal(new[] { failing.connId, silent.connId }.Order(), _udp.Kicked.Order());
        // Each connection is judged once: a second sweep has nothing left to do.
        Assert.Empty(Transport.KickUnauthenticated(DateTime.UtcNow.AddSeconds(122)));
    }
}
