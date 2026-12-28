extern alias balancer;

using System.Net;
using System.Reflection;
using System.Text;
using Newtonsoft.Json.Linq;
using Xunit;
using BalancerApi = balancer::PurrBalancer.HTTPRestAPI;
using BalancerResponse = balancer::PurrBalancer.ApiResponse;

namespace PurrLay.Tests;

/// <summary>A relay the balancer lost sight of keeps its rooms, or gets them back.</summary>
public sealed class RoomRecoveryTests
{
    static readonly TimeSpan Grace = TimeSpan.FromSeconds(45);

    [Fact]
    public async Task OneMissedPingKeepsARelayThatStillSendsHeartbeats()
    {
        await using var host = await RoomTestHost.StartAsync();
        var dead = "http://127.0.0.1:9";
        await RegisterAsync(host, dead);
        try
        {
            await host.SendAsync(host.RoomRequest("/registerRoom", "missed-ping", endpoint: dead));

            await CheckRelaysAsync(dead, Grace);
            Assert.NotNull(await host.ListedRoomAsync());

            await CheckRelaysAsync(dead, TimeSpan.Zero);
            Assert.Null(await host.ListedRoomAsync());
            Assert.DoesNotContain((await host.SendAsync(new TestHttpRequest("/servers")))["servers"]!,
                server => (string?)server["apiEndpoint"] == dead);
        }
        finally { await RegisterAsync(host, dead, "/unregisterServer"); }
    }

    [Fact]
    public async Task ARelayTheBalancerForgotRegistersItsOpenRoomsAgainWithTheirPlayers()
    {
        await using var host = await RoomTestHost.StartAsync();
        using var settings = new HeartbeatSettings(host.Region);
        using var stop = new CancellationTokenSource();
        var heartbeats = Program.RegisterRelayToBalancer(stop.Token, TimeSpan.FromMilliseconds(50));
        try
        {
            var secret = await CreateOnceRegisteredAsync(host);
            host.Authenticate(secret);
            host.Authenticate(host.CurrentRoom().clientSecret!);
            await host.WaitForCountAsync(2);

            await host.SendAsync(host.ServerRequest("/unregisterServer", Program.ProcessInstanceId));

            await host.WaitForCountAsync(2);
            Assert.Equal(host.CurrentRoom().clientSecret, (string?)(await host.JoinAsync())["secret"]);
        }
        finally
        {
            stop.Cancel();
            await heartbeats;
        }
    }

    [Fact]
    public async Task ARoomWhoseNameWasTakenMeanwhileComesBackOnceTheNameIsFree()
    {
        await using var host = await RoomTestHost.StartAsync();
        await Lobby.CreateRoom(host.Region, host.Name);
        var mine = host.CurrentRoom().instanceId;
        await host.SendAsync(host.ServerRequest("/unregisterServer"));
        await host.RegisterServerAsync();
        await host.SendAsync(host.RoomRequest("/registerRoom", "someone-else"));

        Lobby.MarkRoomsForgotten();
        await Lobby.RegisterRoomsAgain();
        Assert.Equal("someone-else", RegisteredInstance(host));

        await host.SendAsync(host.RoomRequest("/unregisterRoom", "someone-else"));
        await Lobby.RegisterRoomsAgain();
        Assert.Equal(mine, RegisteredInstance(host));
    }

    [Fact]
    public async Task ARegistrationThatArrivesAfterItsRoomEndedIsRefused()
    {
        await using var host = await RoomTestHost.StartAsync();
        await host.SendAsync(host.RoomRequest("/registerRoom", "ended"));
        await host.SendAsync(host.RoomRequest("/unregisterRoom", "ended"));
        Assert.Equal(HttpStatusCode.Gone, (await BalancerApi.OnRequest(host.RoomRequest("/registerRoom", "ended"))).status);

        // Replaced counts as ended, also when the balancer had lost it
        await host.SendAsync(host.RoomRequest("/registerRoom", "second", "never-seen"));
        await host.SendAsync(host.RoomRequest("/unregisterRoom", "second"));
        Assert.Equal(HttpStatusCode.Gone, (await BalancerApi.OnRequest(host.RoomRequest("/registerRoom", "never-seen"))).status);
        Assert.Null(await host.ListedRoomAsync());
    }

    [Fact]
    public async Task HeartbeatsKeepTheirRegistrationUntilTheRelayIsRemovedOrReplaced()
    {
        await using var host = await RoomTestHost.StartAsync();
        async Task<string?> BeatAsync(string? process = null) =>
            (string?)(await host.SendAsync(host.ServerRequest("/registerServer", process)))["registration"];

        var first = await BeatAsync();
        Assert.False(string.IsNullOrEmpty(first));
        Assert.Equal(first, await BeatAsync());
        await host.SendAsync(host.ServerRequest("/unregisterServer"));
        var second = await BeatAsync();
        Assert.NotEqual(first, second);
        Assert.NotEqual(second, await BeatAsync("another-process"));
    }

    [Fact]
    public async Task ALostPlayerCountIsSentAgain()
    {
        await using var host = await RoomTestHost.StartAsync();
        var secret = await Lobby.CreateRoom(host.Region, host.Name);
        host.FailCounts = 1;
        host.Authenticate(secret);
        await host.WaitForCountAsync(1);
        Assert.Equal(0, host.FailCounts);
    }

    [Fact]
    public async Task ATakenNameIsToldApartFromAnOutageForClientsThatAsk()
    {
        await using var host = await RoomTestHost.StartAsync();
        host.Authenticate(await Lobby.CreateRoom(host.Region, host.Name));

        var asking = host.RoomRequest("/allocate_ws");
        asking.Headers.Add("Accept", "application/json, application/vnd.purrnet.room-conflict+json");
        var response = await BalancerApi.OnRequest(asking);
        Assert.Equal(HttpStatusCode.Conflict, response.status);
        Assert.Equal("room_in_use", (string?)JObject.Parse(Encoding.UTF8.GetString(response.data))["code"]);

        var old = await Assert.ThrowsAsync<Exception>(() => BalancerApi.OnRequest(host.RoomRequest("/allocate_ws")));
        Assert.Equal("Room already exists", old.Message);
    }

    [Theory]
    [InlineData(HttpStatusCode.Conflict, """{"error":"PurrBalancer: Room already registered","code":"room_already_registered"}""", true)]
    [InlineData(HttpStatusCode.Conflict, """{"error":"PurrBalancer: Room already registered"}""", true)]
    [InlineData(HttpStatusCode.Conflict, """{"error":"PurrBalancer: Relay instance changed"}""", false)]
    [InlineData(HttpStatusCode.Conflict, "not json", false)]
    [InlineData(HttpStatusCode.InternalServerError, """{"code":"room_already_registered"}""", false)]
    public void OnlyATakenNameIsARoomConflict(HttpStatusCode status, string body, bool conflict) =>
        Assert.Equal(conflict, HTTPRestAPI.RegistrationConflict(new HttpRequestException(body, null, status)));

    [Fact]
    public async Task TheRoomListIsPaged()
    {
        await using var host = await RoomTestHost.StartAsync();
        var names = Enumerable.Range(0, 120).Select(index => $"{host.Name}-{index}").ToArray();
        foreach (var name in names)
        {
            var request = host.RoomRequest("/registerRoom", name);
            request.Headers["name"] = name;
            await host.SendAsync(request);
        }

        var listed = new List<string>();
        for (var page = 0;; page++)
        {
            var answer = await host.SendAsync(Page(page));
            var rooms = answer["results"]!.Select(room => (string)room["name"]!).ToArray();
            Assert.True(rooms.Length <= 50);
            Assert.True((int)answer["total"]! >= names.Length);
            if (rooms.Length == 0) break;
            listed.AddRange(rooms);
        }
        Assert.Equal(names, listed.Where(name => name.StartsWith(host.Name)));
        Assert.Empty((await host.SendAsync(Page(int.MaxValue)))["results"]!);
        Assert.Equal(HttpStatusCode.BadRequest, (await BalancerApi.OnRequest(Page(-1))).status);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("PURRNET")]
    public void OnFlyTheBalancerNeedsASecretOfItsOwn(string? secret)
    {
        var resolve = typeof(BalancerApi).Assembly.GetType("PurrBalancer.Program")!
            .GetMethod("ResolveInternalSecret", BindingFlags.Static | BindingFlags.NonPublic)!;
        Assert.IsType<InvalidOperationException>(
            Assert.Throws<TargetInvocationException>(() => resolve.Invoke(null, [secret, true])).InnerException);
        Assert.Equal("PURRNET", resolve.Invoke(null, [secret, false]));
        Assert.Equal("own", resolve.Invoke(null, ["own", true]));
    }

    static TestHttpRequest Page(int page) => new($"/list?page={page}");

    static string? RegisteredInstance(RoomTestHost host) =>
        RoomTestHost.ReadState<Dictionary<string, string>>(typeof(BalancerApi), "_roomInstanceIds").GetValueOrDefault(host.Name);

    /// <summary>Allocated only after the first heartbeat named this process: before it, the balancer has another one.</summary>
    static async Task<string> CreateOnceRegisteredAsync(RoomTestHost host)
    {
        for (var attempt = 0;; attempt++)
        {
            try { return await Lobby.CreateRoom(host.Region, host.Name); }
            catch (HttpRequestException) when (attempt < 100) { await Task.Delay(20); }
        }
    }

    static Task RegisterAsync(RoomTestHost host, string endpoint, string path = "/registerServer")
    {
        var request = host.ServerRequest(path);
        var body = JObject.Parse(request.DataAsString);
        body["apiEndpoint"] = endpoint;
        request.Data = new MemoryStream(Encoding.UTF8.GetBytes(body.ToString()));
        return host.SendAsync(request);
    }

    /// <summary>One health check, of one relay: the others here are the test's own process and answer.</summary>
    static async Task CheckRelaysAsync(string endpoint, TimeSpan grace)
    {
        using var client = new HttpClient(new OnlyDown(endpoint));
        await (Task)typeof(BalancerApi).GetMethod("CheckRelaysAsync", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [client, grace])!;
    }

    sealed class OnlyDown(string endpoint) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            request.RequestUri!.ToString().StartsWith(endpoint)
                ? throw new HttpRequestException("lost")
                : Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
    }

    sealed class HeartbeatSettings : IDisposable
    {
        readonly string? _region = Environment.GetEnvironmentVariable("HOST_REGION");
        readonly string? _domain = Environment.GetEnvironmentVariable("HOST_DOMAIN");

        public HeartbeatSettings(string region)
        {
            Environment.SetEnvironmentVariable("HOST_REGION", region);
            Environment.SetEnvironmentVariable("HOST_DOMAIN", "127.0.0.1");
        }

        public void Dispose()
        {
            Environment.SetEnvironmentVariable("HOST_REGION", _region);
            Environment.SetEnvironmentVariable("HOST_DOMAIN", _domain);
        }
    }
}
