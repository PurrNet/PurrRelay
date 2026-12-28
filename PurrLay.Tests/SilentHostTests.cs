using System.Net.WebSockets;
using System.Text;
using Newtonsoft.Json.Linq;
using Xunit;

namespace PurrLay.Tests;

/// <summary>
/// A host whose machine loses its power or its network never closes its WebSocket, so it counted as connected until
/// TCP gave up: no player could take its room over, and the match was lost. It is now lost to the relay after
/// `HOST_SILENCE_SECONDS`, once a player asked for the room meanwhile.
/// </summary>
public sealed class SilentHostTests : IDisposable
{
    readonly string? _oldSilence = Environment.GetEnvironmentVariable("HOST_SILENCE_SECONDS");

    public SilentHostTests() => Environment.SetEnvironmentVariable("HOST_SILENCE_SECONDS", "1");

    public void Dispose() => Environment.SetEnvironmentVariable("HOST_SILENCE_SECONDS", _oldSilence);

    /// <summary>A room with one player, whose host is a WebSocket that sends nothing more by itself.</summary>
    sealed class Match(RoomTestHost relay, Room room, ClientWebSocket host, PlayerInfo player) : IAsyncDisposable
    {
        public RoomTestHost Relay => relay;
        public Room Room => room;
        public PlayerInfo Player => player;

        public static async Task<Match> StartAsync(TimeSpan pongEvery = default)
        {
            var relay = await RoomTestHost.StartAsync();
            var secret = await Lobby.CreateRoom(relay.Region, relay.Name);
            var room = relay.CurrentRoom();
            var host = new ClientWebSocket();
            host.Options.KeepAliveInterval = pongEvery;
            await host.ConnectAsync(new Uri($"ws://127.0.0.1:{HTTPRestAPI.webServer!.port}/"), CancellationToken.None);
            var hello = new JObject { ["roomName"] = relay.Name, ["clientSecret"] = secret };
            await host.SendAsync(Encoding.UTF8.GetBytes(hello.ToString()), WebSocketMessageType.Binary, true, CancellationToken.None);
            await RoomTestHost.WaitUntilAsync(() => Transport.HasRoomHost(room.roomId));
            var player = relay.Authenticate(room.clientSecret!);
            await relay.WaitForCountAsync(2);
            return new Match(relay, room, host, player);
        }

        public MigrationRoomSnapshot TakeOver() => Lobby.ClaimMigration(relay.Name, room.clientSecret!, "survivor", 0);

        public void IsRefused() =>
            Assert.Equal("host_connected", Assert.Throws<MigrationClaimRejectedException>(() => TakeOver()).Code);

        public Task SaysItIsThere() => host.SendAsync(new[] { (byte)HOST_PACKET_TYPE.SEND_KEEPALIVE },
            WebSocketMessageType.Binary, true, CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            host.Abort();
            host.Dispose();
            await RoomTestHost.WaitUntilAsync(() => Transport.GetRoomMembers(room.roomId).All(member => member.Player.isUdp));
            await relay.DisposeAsync();
        }
    }

    [Fact]
    public async Task AHostThatVanishedIsDisconnectedAndAPlayerGetsItsRoom()
    {
        await using var match = await Match.StartAsync();
        match.IsRefused();
        Assert.Empty(Transport.KickSilentHosts());
        Assert.True(Transport.HasRoomHost(match.Room.roomId));

        await Task.Delay(2200);
        Assert.Single(Transport.KickSilentHosts());

        // As when a host leaves: its players are disconnected, so that they ask again, and the room stays for them.
        await RoomTestHost.WaitUntilAsync(() => !Transport.HasRoomHost(match.Room.roomId));
        await RoomTestHost.WaitUntilAsync(() => match.Relay.Udp.Kicked.Contains(match.Player.connId));
        var claim = match.TakeOver();
        Assert.Equal(1, claim.generation);
        match.Relay.Authenticate(claim.hostSecret!);
        match.Relay.Authenticate((string)(await match.Relay.JoinAsync())["secret"]!);
        await match.Relay.WaitForCountAsync(2);
    }

    [Fact]
    public async Task APlayerWhoAsksAfterTheSilenceGetsTheRoomAtOnce()
    {
        await using var match = await Match.StartAsync();
        var host = Transport.GetRoomMembers(match.Room.roomId).Single(member => member.IsHost).Player;
        await Task.Delay(1200);
        Assert.Equal(1, match.TakeOver().generation);
        Assert.False(Transport.HasRoomHost(match.Room.roomId));
        await RoomTestHost.WaitUntilAsync(() => HTTPRestAPI.webServer!.SilentFor(host.connId) == null); // Disconnected
    }

    [Fact]
    public async Task AQuietHostThatNobodyMissesStays()
    {
        await using var match = await Match.StartAsync();
        await Task.Delay(2200);
        Assert.Empty(Transport.KickSilentHosts());
        Assert.True(Transport.HasRoomHost(match.Room.roomId));
    }

    [Fact]
    public async Task AHostHeardAgainSinceTheRefusalStays()
    {
        await using var match = await Match.StartAsync();
        match.IsRefused();
        await Task.Delay(700);
        await match.SaysItIsThere();
        await Task.Delay(1700);
        Assert.Empty(Transport.KickSilentHosts());
        Assert.True(Transport.HasRoomHost(match.Room.roomId));
    }

    [Fact]
    public async Task AHostThatOnlyAnswersOnItsSocketIsThere()
    {
        await using var match = await Match.StartAsync(pongEvery: TimeSpan.FromMilliseconds(200));
        match.IsRefused();
        await Task.Delay(2200);
        Assert.Empty(Transport.KickSilentHosts());
        match.IsRefused();
    }

    [Fact]
    public async Task WithoutALimitAHostMayStaySilent()
    {
        Environment.SetEnvironmentVariable("HOST_SILENCE_SECONDS", "0");
        await using var match = await Match.StartAsync();
        match.IsRefused();
        await Task.Delay(2200);
        Assert.Empty(Transport.KickSilentHosts());
        match.IsRefused();
    }
}
