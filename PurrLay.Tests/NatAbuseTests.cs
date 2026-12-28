extern alias udpv2;

using System.Net;
using System.Net.Sockets;
using LiteNetLib;
using Xunit;
using RelayUdpServerV2 = udpv2::PurrLay.UdpServerV2;

namespace PurrLay.Tests;

/// <summary>
/// The relay mediates NAT introductions for the peers it told to punch, and nothing else: it must never punch on
/// anyone's behalf (an open UDP reflector toward any address) and never pair strangers who made up a token.
/// The relay runs in process on loopback; the "attackers" are plain LiteNetLib managers.
/// </summary>
public sealed class NatAbuseTests : IDisposable
{
    readonly string? _oldLoopback = Environment.GetEnvironmentVariable("RELAY_LISTEN_LOOPBACK");
    readonly List<IDisposable> _cleanup = new();
    readonly List<NetManager> _managers = new();
    int _nextConnId;

    public NatAbuseTests() => Environment.SetEnvironmentVariable("RELAY_LISTEN_LOOPBACK", "true");

    public void Dispose()
    {
        foreach (var manager in _managers) manager.Stop();
        foreach (var item in _cleanup) item.Dispose();
        Environment.SetEnvironmentVariable("RELAY_LISTEN_LOOPBACK", _oldLoopback);
    }

    static int FreeUdpPort()
    {
        using var probe = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)probe.Client.LocalEndPoint!).Port;
    }

    (RelayUdpServerV2 relay, IPEndPoint endpoint) StartRelay(UdpServerCallbacks? callbacks = null)
    {
        var port = FreeUdpPort();
        var relay = new RelayUdpServerV2(port, callbacks ?? new UdpServerCallbacks
        {
            ReserveConnId = _ => Interlocked.Increment(ref _nextConnId),
            OnClientLeft = _ => { },
            OnDataReceived = (_, _) => { }
        });
        _cleanup.Add(relay);
        return (relay, new IPEndPoint(IPAddress.Loopback, port));
    }

    (NetManager manager, EventBasedNatPunchListener nat) StartPeer(EventBasedNetListener? listener = null)
    {
        var nat = new EventBasedNatPunchListener();
        var manager = new NetManager(listener ?? new EventBasedNetListener())
        {
            NatPunchEnabled = true,
            UnsyncedEvents = true
        };
        manager.NatPunchModule.UnsyncedEvents = true;
        manager.NatPunchModule.Init(nat);
        Assert.True(manager.Start(IPAddress.Loopback, IPAddress.IPv6Loopback, 0));
        _managers.Add(manager);
        return (manager, nat);
    }

    [Fact]
    public async Task RelayNeverPunchesAnAddressSomeoneElseNamed()
    {
        var (_, relay) = StartRelay();
        using var victim = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var victimEndpoint = (IPEndPoint)victim.Client.LocalEndPoint!;
        var (attacker, _) = StartPeer();

        // An "introduction" that names the relay as one side and the victim as the other: a relay that handles
        // introduction responses then sends its punches to the victim, from its own address.
        attacker.NatPunchModule.NatIntroduce(relay, relay, victimEndpoint, victimEndpoint, "made-up");

        var fromRelay = 0;
        using var window = new CancellationTokenSource(TimeSpan.FromSeconds(1.5));
        try
        {
            while (true)
            {
                var datagram = await victim.ReceiveAsync(window.Token);
                if (datagram.RemoteEndPoint.Port == relay.Port) fromRelay++;
            }
        }
        catch (OperationCanceledException) { }

        Assert.Equal(0, fromRelay);
    }

    [Fact]
    public async Task RelayDoesNotPairStrangersWhoMadeUpAToken()
    {
        var (_, relay) = StartRelay();
        var (first, firstNat) = StartPeer();
        var (second, secondNat) = StartPeer();
        var introduced = 0;
        firstNat.NatIntroductionSuccess += (_, _, _) => Interlocked.Increment(ref introduced);
        secondNat.NatIntroductionSuccess += (_, _, _) => Interlocked.Increment(ref introduced);

        // Neither is connected to the relay and the relay never issued this token.
        first.NatPunchModule.SendNatIntroduceRequest(relay, "made-up-token");
        second.NatPunchModule.SendNatIntroduceRequest(relay, "made-up-token");

        await Task.Delay(1500);
        Assert.Equal(0, Volatile.Read(ref introduced));
    }

    [Fact]
    public async Task PeersTheRelayToldToPunchAreStillIntroduced()
    {
        var reserved = new List<int>();
        var (_, relay) = StartRelay(new UdpServerCallbacks
        {
            ReserveConnId = _ =>
            {
                var id = Interlocked.Increment(ref _nextConnId);
                lock (reserved) reserved.Add(id);
                return id;
            },
            OnClientLeft = _ => { },
            OnDataReceived = (_, _) => { },
            NatIntroductionPeers = token => token == "issued" && reserved.Count == 2 ? (reserved[0], reserved[1]) : null
        });
        var (host, hostNat) = StartPeer();
        var (client, clientNat) = StartPeer();
        host.Connect(relay, "PurrNet");
        client.Connect(relay, "PurrNet");
        for (var i = 0; i < 50 && Volatile.Read(ref _nextConnId) < 2; i++) await Task.Delay(50);
        Assert.Equal(2, reserved.Count);

        var introduced = new TaskCompletionSource();
        var successes = 0;
        void Count(IPEndPoint _, NatAddressType __, string token)
        {
            if (token == "issued" && Interlocked.Increment(ref successes) == 2) introduced.TrySetResult();
        }
        hostNat.NatIntroductionSuccess += Count;
        clientNat.NatIntroductionSuccess += Count;

        host.NatPunchModule.SendNatIntroduceRequest(relay, "issued");
        client.NatPunchModule.SendNatIntroduceRequest(relay, "issued");

        Assert.Same(introduced.Task, await Task.WhenAny(introduced.Task, Task.Delay(5000)));
    }
}
