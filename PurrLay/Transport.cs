using System.Security.Cryptography;
using System.Text;
using Newtonsoft.Json;

namespace PurrLay;

public static partial class Transport
{
    /// <summary>
    /// DeliveryMethod.ReliableOrdered byte value — same across LiteNetLib v1 and v2.
    /// </summary>
    public const byte RELIABLE_ORDERED = 2;

    static readonly Dictionary<PlayerInfo, ulong> _clientToRoom = new();
    static readonly Dictionary<ulong, List<PlayerInfo>> _roomToClients = new();
    static readonly Dictionary<ulong, PlayerInfo> _roomToHost = new();
    static readonly HashSet<PlayerInfo> _awaitingHost = new();
    static readonly Dictionary<int, bool> _connToUDP = new();
    // connIds of peers that authenticated with `nat = true` (support NAT hole-punching).
    static readonly HashSet<int> _natCapable = new();
    static readonly object _transportLock = Lobby.SyncRoot;

    [ThreadStatic] static PacketWriter? _writerField;
    static PacketWriter _writer => _writerField ??= new PacketWriter();

    public static bool TryGetRoomPlayerCount(ulong roomId, out int count)
    {
        count = default;
        lock (_transportLock)
        {
            return _roomToClients.TryGetValue(roomId, out var list) && (count = list.Count) > 0;
        }
    }

    public static int GetTotalConnectionCount()
    {
        lock (_transportLock)
        {
            return _clientToRoom.Count;
        }
    }

    internal static int GetTransportConnectionCount()
    {
        lock (_transportLock) return _connToUDP.Count;
    }

    internal static bool HasAdmittedPlayers(ulong roomId)
    {
        lock (_transportLock)
            return _roomToClients.TryGetValue(roomId, out var list) && list.Any(player => !_awaitingHost.Contains(player));
    }

    internal static List<PlayerInfo> RemoveClientsAwaitingHost(ulong roomId)
    {
        var removed = new List<PlayerInfo>();
        lock (_transportLock)
        {
            if (!_roomToClients.TryGetValue(roomId, out var list))
                return removed;

            for (var i = list.Count - 1; i >= 0; i--)
            {
                var client = list[i];
                if (!_awaitingHost.Remove(client))
                    continue;

                list.RemoveAt(i);
                _clientToRoom.Remove(client);
                removed.Add(client);
            }
        }
        return removed;
    }

    internal static List<(PlayerInfo Player, bool IsHost)> GetRoomMembers(ulong roomId)
    {
        var members = new List<(PlayerInfo, bool)>();
        lock (_transportLock)
        {
            if (!_roomToClients.TryGetValue(roomId, out var list))
                return members;
            var hasHost = _roomToHost.TryGetValue(roomId, out var host);
            foreach (var player in list)
                members.Add((player, hasHost && host == player));
        }
        return members;
    }

    internal static void RemoveEmptyRoomState(ulong roomId)
    {
        lock (_transportLock)
        {
            if (TryGetRoomPlayerCount(roomId, out _))
                return;
            _roomToClients.Remove(roomId);
            _roomToHost.Remove(roomId);
        }
    }

    public static int ReserveConnId(bool isUdp)
    {
        lock (_transportLock)
        {
            if (RelayDeployment.Retired) return 0;
            // Random, not sequential: a pipe client addresses its peer by connId alone, so a guessable id would let
            // anyone push data into someone else's pipe. 0 means "refused" to the UDP servers.
            int connId;
            do connId = RandomNumberGenerator.GetInt32(1, int.MaxValue);
            while (_connToUDP.ContainsKey(connId));
            _connToUDP[connId] = isUdp;
            _unauthenticatedSince[connId] = DateTime.UtcNow;
            return connId;
        }
    }

    // When each connection opened, until the deadline sweep has seen it authenticated (in a room, waiting for a
    // host, or a pipe) or has disconnected it.
    static readonly Dictionary<int, DateTime> _unauthenticatedSince = new();

    /// <summary>Every connection the relay has open (tests: what a test left behind).</summary>
    internal static HashSet<int> OpenConnectionIds()
    {
        lock (_transportLock) return _connToUDP.Keys.ToHashSet();
    }

    /// <summary>
    /// Disconnect every connection that opened more than `AUTH_TIMEOUT_SECONDS` (default 60, 0 = never) before
    /// <paramref name="now"/> and has not authenticated. Returns the ids it disconnected.
    /// </summary>
    internal static List<int> KickUnauthenticated(DateTime now)
    {
        // 60, not 20: a browser's connection counts from the WebRTC gateway's bridge, before ICE, DTLS and the data
        // channels (up to the gateway's own 20 s), and signs in only after that; on a lossy link successful setups
        // were measured at up to ~23 s. Native clients sign in within milliseconds, so 60 costs nothing.
        var timeout = TimeSpan.FromSeconds(Math.Max(0, PurrBalancer.Env.TryGetIntOrDefault("AUTH_TIMEOUT_SECONDS", 60)));
        if (timeout == TimeSpan.Zero) return [];
        List<PlayerInfo>? kick = null;
        lock (_transportLock)
        {
            if (_unauthenticatedSince.Count == 0)
                return [];

            List<int>? expired = null;
            foreach (var (connId, since) in _unauthenticatedSince)
            {
                if (now - since < timeout) continue;
                (expired ??= new List<int>()).Add(connId);
            }

            if (expired == null)
                return [];

            foreach (var connId in expired)
            {
                _unauthenticatedSince.Remove(connId);
                if (!_connToUDP.TryGetValue(connId, out var isUdp)) continue;
                var player = new PlayerInfo(connId, isUdp);
                if (_clientToRoom.ContainsKey(player) || PipeRelay.IsClient(connId)) continue;
                (kick ??= new List<PlayerInfo>()).Add(player);
            }
        }
        if (kick == null)
            return [];

        var kickedIds = new List<int>(kick.Count);
        foreach (var player in kick)
        {
            kickedIds.Add(player.connId);
            if (player.isUdp)
                HTTPRestAPI.GetUdpServerForConnection(player.connId)?.KickClient(player.connId);
            else
                HTTPRestAPI.webServer?.KickClient(player.connId);
        }
        Console.WriteLine($"Disconnected {kick.Count} connection(s) that did not authenticate within {timeout.TotalSeconds:0} s");
        return kickedIds;
    }

    /// <summary>Runs <see cref="KickUnauthenticated"/> every 5 seconds for the life of the relay.</summary>
    public static async Task RunAuthDeadlineAsync()
    {
        while (true)
        {
            try
            {
                await Task.Delay(5000);
                KickUnauthenticated(DateTime.UtcNow);
            }
            catch (Exception e)
            {
                await Console.Error.WriteLineAsync($"Error in auth deadline task: {e.Message}\n{e.StackTrace}");
            }
        }
    }

    public static bool HasRoomHost(ulong roomId)
    {
        lock (_transportLock)
            return _roomToHost.ContainsKey(roomId);
    }

    /// <summary>A player refused a takeover joins the room instead: its host is not disconnected before that has settled.</summary>
    static readonly TimeSpan TakeoverSettles = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long a room's host may send nothing before a player who lost it can take the room over: `HOST_SILENCE_SECONDS`
    /// (default 15, 0 = however long). A machine that loses its power or its network never closes its WebSocket, so
    /// without this it counts as connected until TCP gives up, minutes later.
    /// </summary>
    static TimeSpan? HostSilence =>
        PurrBalancer.Env.TryGetIntOrDefault("HOST_SILENCE_SECONDS", 15) is > 0 and var seconds ? TimeSpan.FromSeconds(seconds) : null;

    /// <summary>
    /// The room's host and how long it has been silent, when it is a WebSocket. Null for the others: LiteNetLib and
    /// the WebRTC gateway notice a lost peer by themselves.
    /// </summary>
    static (PlayerInfo Host, TimeSpan For)? HostSilent(ulong roomId)
    {
        lock (_transportLock)
            return _roomToHost.TryGetValue(roomId, out var host) && !host.isUdp &&
                   HTTPRestAPI.webServer?.SilentFor(host.connId) is { } silent ? (host, silent) : null;
    }

    /// <summary>True when the room has a host that has been silent for so long that it counts as lost.</summary>
    internal static bool IsHostSilent(ulong roomId) => HostSilent(roomId) is { } silent && silent.For >= HostSilence;

    /// <summary>
    /// Disconnect every host that has been silent for <see cref="HostSilence"/> and that a player asked to take over from
    /// meanwhile, as if it had left: its players are disconnected too, and the first to ask again gets the room. A quiet
    /// host nobody misses stays, since one alone in its room, or in a hidden browser tab, may send nothing for minutes.
    /// Returns the ids of the hosts.
    /// </summary>
    internal static List<int> KickSilentHosts()
    {
        var kicked = new List<int>();
        if (HostSilence is not { } limit) return kicked;
        var now = DateTime.UtcNow;
        foreach (var (roomId, refusedAt) in Lobby.RefusedTakeovers())
        {
            if (now - refusedAt < TakeoverSettles) continue;
            // Refused before the host was last heard: that host came back
            if (HostSilent(roomId) is not { } silent || silent.For < limit || refusedAt < now - silent.For) continue;
            Console.WriteLine($"Disconnected the host of room {roomId}: silent for {silent.For.TotalSeconds:0} s while a player waits to take over");
            kicked.Add(silent.Host.connId);
            KickPlayer(silent.Host);
        }
        return kicked;
    }

    /// <summary>Runs <see cref="KickSilentHosts"/> every second for the life of the relay.</summary>
    public static async Task RunHostSilenceAsync()
    {
        while (true)
        {
            try
            {
                await Task.Delay(1000);
                KickSilentHosts();
            }
            catch (Exception e)
            {
                await Console.Error.WriteLineAsync($"Error in host silence task: {e.Message}\n{e.StackTrace}");
            }
        }
    }

    public static void ReleaseRoomHostForMigration(ulong roomId)
    {
        PlayerInfo host;
        List<PlayerInfo> directClients;
        int count = -1;

        lock (_transportLock)
        {
            if (!_roomToHost.TryGetValue(roomId, out host))
                return;

            FinishPendingWebRtcP2PForHost(host);
            directClients = _roomToClients.TryGetValue(roomId, out var members)
                ? members.Where(player => _webRtcDirectClients.Contains(player.connId)).ToList()
                : [];
            _roomToHost.Remove(roomId);

            _clientToRoom.Remove(host);
            foreach (var client in directClients) _clientToRoom.Remove(client);

            if (_roomToClients.TryGetValue(roomId, out var clients))
            {
                clients.Remove(host);
                foreach (var client in directClients) clients.Remove(client);
                count = clients.Count;
            }

            if (count >= 0)
                Lobby.UpdateRoomPlayerCount(roomId, count);
        }

        KickPlayer(host);
        foreach (var client in directClients) KickPlayer(client);
    }

    internal static void KickPlayer(PlayerInfo player)
    {
        if (player.isUdp)
            HTTPRestAPI.GetUdpServerForConnection(player.connId)?.KickClient(player.connId);
        else HTTPRestAPI.webServer?.KickClient(player.connId);
    }

    static void SendClientsDisconnected(ulong roomId, PlayerInfo player)
    {
        PlayerInfo host;
        lock (_transportLock)
        {
            if (!_roomToHost.TryGetValue(roomId, out host))
                return;
        }

        _writer.Reset();
        _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_CLIENT_DISCONNECTED);
        _writer.Put(player.connId);

        var segment = _writer.AsReadOnlySpan();

        if (host.isUdp)
             HTTPRestAPI.GetUdpServerForConnection(host.connId)?.SendOne(host.connId, segment, RELIABLE_ORDERED);
        else HTTPRestAPI.webServer?.SendOne(host.connId, segment);
    }

    public static void OnServerReceivedData(PlayerInfo sender, ArraySegment<byte> data)
    {
        if (data.Array == null || data.Count == 0)
            return;

        RelayMetrics.Received(data.Count);

        // Pipe clients are routed separately — no rooms, no host
        if (PipeRelay.IsClient(sender.connId))
        {
            PipeRelay.OnData(sender, data);
            return;
        }

        bool authenticated;
        lock (_transportLock)
        {
            authenticated = _clientToRoom.ContainsKey(sender);
        }

        if (!authenticated)
        {
            TryToAuthenticate(sender, data);
            return;
        }

        ulong roomId;
        PlayerInfo hostId;
        lock (_transportLock)
        {
            if (!_clientToRoom.TryGetValue(sender, out roomId))
                return;

            if (!_roomToHost.TryGetValue(roomId, out hostId))
                return;

            if ((hostId == sender && data[0] == (byte)HOST_PACKET_TYPE.WEBRTC_P2P) ||
                (hostId != sender && sender.isUdp && data[0] == 255))
            {
                ReceiveWebRtcP2PControl(sender, roomId, hostId,
                    new ArraySegment<byte>(data.Array, data.Offset + 1, data.Count - 1));
                return;
            }

            if (_pendingWebRtcClients.ContainsKey(sender.connId) || _webRtcDirectClients.Contains(sender.connId))
                return;
        }

        if (hostId == sender)
        {
            var type = (HOST_PACKET_TYPE)data.Array[data.Offset];
            var subData = new ArraySegment<byte>(data.Array, data.Offset + 1, data.Count - 1);

            if (subData.Array == null)
                return;

            switch (type)
            {
                case HOST_PACKET_TYPE.SEND_KEEPALIVE:
                    break;
                case HOST_PACKET_TYPE.SEND_ONE:
                {
                    const int metdataLength = sizeof(int);
                    if (subData.Count < metdataLength + (sender.isUdp ? 1 : 0))
                        break;

                    int target = subData.Array[subData.Offset + 0] |
                                 subData.Array[subData.Offset + 1] << 8 |
                                 subData.Array[subData.Offset + 2] << 16 |
                                 subData.Array[subData.Offset + 3] << 24;

                    bool isUDP;
                    bool isValidTarget;
                    lock (_transportLock)
                    {
                        if (!_connToUDP.TryGetValue(target, out isUDP))
                            break;

                        isValidTarget = _clientToRoom.TryGetValue(new PlayerInfo(target, isUDP), out var room) && room == roomId;
                        isValidTarget &= !_pendingWebRtcClients.ContainsKey(target) && !_webRtcDirectClients.Contains(target);
                    }

                    if (!isValidTarget)
                        break;

                    ArraySegment<byte> rawData;
                    byte method = RELIABLE_ORDERED;

                    if (sender.isUdp)
                    {
                        rawData = new ArraySegment<byte>(
                            subData.Array, subData.Offset + metdataLength + 1, subData.Count - metdataLength - 1);
                        method = subData.Array[subData.Offset + 4];
                    }
                    else
                    {
                        rawData = new ArraySegment<byte>(
                            subData.Array, subData.Offset + metdataLength, subData.Count - metdataLength);
                    }

                    if (isUDP)
                    {
                        HTTPRestAPI.GetUdpServerForConnection(target)?.SendOne(target, rawData, method);
                    }
                    else
                    {
                        HTTPRestAPI.webServer?.SendOne(target, rawData);
                    }
                    RelayMetrics.Relayed(rawData.Count);
                    break;
                }
                case HOST_PACKET_TYPE.KICK_PLAYER:
                {
                    if (subData.Count < sizeof(int))
                        break;

                    int target = subData.Array[subData.Offset + 0] |
                                 subData.Array[subData.Offset + 1] << 8 |
                                 subData.Array[subData.Offset + 2] << 16 |
                                 subData.Array[subData.Offset + 3] << 24;

                    PlayerInfo targetPlayer;
                    bool isValidTarget;
                    lock (_transportLock)
                    {
                        if (!_connToUDP.TryGetValue(target, out var isUDP))
                            break;

                        targetPlayer = new PlayerInfo(target, isUDP);

                        // Verify target is in the same room
                        if (!_clientToRoom.TryGetValue(targetPlayer, out var targetRoomId) || targetRoomId != roomId)
                            break;

                        // Verify target is not the host (host can't kick themselves)
                        if (_roomToHost.TryGetValue(roomId, out var host) && host.Equals(targetPlayer))
                            break;

                        isValidTarget = true;
                    }

                    if (!isValidTarget)
                        break;

                    // Release lock before calling external methods
                    KickPlayer(targetPlayer);
                    break;
                }
            }
        }
        else
        {
            // Client
            PlayerInfo host;
            lock (_transportLock)
            {
                if (!_roomToHost.TryGetValue(roomId, out host))
                    return;
            }

            if (data.Count <= 1)
                return;

            _writer.Reset();

            var connId = sender.connId;

            _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_CLIENT_DATA);
            _writer.Put(connId);

            if (sender.isUdp)
                 _writer.Put(data.Array, data.Offset + 1, data.Count - 1);
            else _writer.Put(data.Array, data.Offset, data.Count);

            var segment = _writer.AsReadOnlySpan();

            if (host.isUdp)
            {
                byte method = sender.isUdp ? data[0] : RELIABLE_ORDERED;
                HTTPRestAPI.GetUdpServerForConnection(host.connId)?.SendOne(host.connId, segment, method);
            }
            else
            {
                HTTPRestAPI.webServer?.SendOne(host.connId, segment);
            }
            RelayMetrics.Relayed(segment.Length);
        }
    }

    public static void OnClientLeft(PlayerInfo conn)
    {
        // Always clean up connection tracking regardless of client type
        lock (_transportLock)
        {
            _connToUDP.Remove(conn.connId);
            _unauthenticatedSince.Remove(conn.connId);
            _natCapable.Remove(conn.connId);
        }
        HTTPRestAPI.RemoveUdpVersionTracking(conn.connId);

        // Pipe clients are tracked separately — no room cleanup needed
        if (PipeRelay.RemoveClient(conn.connId))
            return;

        ulong roomId;
        bool isHost = false;
        List<PlayerInfo>? clientsList;
        bool notifyHost = false;

        lock (_transportLock)
        {
            bool hadRoom = _clientToRoom.Remove(conn, out roomId);
            _awaitingHost.Remove(conn);
            RemoveWebRtcP2PPeer(conn);
            if (!hadRoom)
                return;

            if (_roomToHost.TryGetValue(roomId, out var hostId) && hostId.Equals(conn))
            {
                // Remove room host
                _roomToHost.Remove(roomId);
                isHost = true;

                // Get clients list before removing
                if (_roomToClients.Remove(roomId, out clientsList))
                {
                    var remainingClients = new List<PlayerInfo>();
                    for (var i = 0; i < clientsList.Count; i++)
                    {
                        var client = clientsList[i];
                        if (client.Equals(conn))
                            continue;

                        _clientToRoom.Remove(client);
                        remainingClients.Add(client);
                    }

                    clientsList = remainingClients;
                }

                // A client on a direct link leaves the relay before the relay notices the lost host.
                if (clientsList is { Count: > 0 } || Lobby.IsTakeoverWaiting(roomId))
                    Lobby.UpdateRoomPlayerCount(roomId, 0);
                else
                    Lobby.RemoveRoom(roomId);
            }
            else if (_roomToClients.TryGetValue(roomId, out clientsList))
            {
                clientsList.Remove(conn);
                Lobby.UpdateRoomPlayerCount(roomId, clientsList.Count);
                notifyHost = true;
            }
        }

        if (isHost)
        {
            // Kick clients so they observe host loss. Keep the room around briefly when
            // clients existed so one of them can claim it for host migration.
            if (clientsList != null)
            {
                for (var i = 0; i < clientsList.Count; i++)
                    KickPlayer(clientsList[i]);
            }
        }
        else if (notifyHost)
        {
            SendClientsDisconnected(roomId, conn);
        }
    }

    static void TryToAuthenticate(PlayerInfo player, ArraySegment<byte> data)
    {
        try
        {
            if (data.Array == null)
            {
                SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATION_FAILED);
                Console.Error.WriteLine("Authentication failed: data is null");
                return;
            }

            var str = Encoding.UTF8.GetString(data.Array, data.Offset, data.Count);
            var auth = JsonConvert.DeserializeObject<ClientAuthenticate>(str);

            // Pipe connections — no room, no host, just forwarding
            if (auth.pipe)
            {
                lock (_transportLock)
                {
                    if (RelayDeployment.Retired || !_connToUDP.ContainsKey(player.connId)) return;
                    PipeRelay.AddClient(player);
                }

                _writer.Reset();
                _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_PIPE_AUTHENTICATED);
                _writer.Put(player.connId);

                var segment = _writer.AsReadOnlySpan();
                if (player.isUdp)
                    HTTPRestAPI.GetUdpServerForConnection(player.connId)?.SendOne(player.connId, segment, RELIABLE_ORDERED);
                else HTTPRestAPI.webServer?.SendOne(player.connId, segment);
                return;
            }

            ReleaseHostReconnectingWith(player, auth);

            Room? room;
            bool isHost = false;
            List<PlayerInfo>? existingClients = null;
            List<PlayerInfo>? waitingClients = null;
            bool hadExistingClients = false;
            bool awaitingWebRtcP2P = false;
            bool awaitingHost = false;

            lock (_transportLock)
            {
                if (RelayDeployment.Retired || !_connToUDP.ContainsKey(player.connId)) return;
                if (string.IsNullOrWhiteSpace(auth.roomName) || string.IsNullOrWhiteSpace(auth.clientSecret) ||
                    !Lobby.TryGetRoom(auth.roomName, out room) || room == null)
                {
                    SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATION_FAILED);
                    Console.Error.WriteLine("Authentication failed: invalid room or secrets");
                    return;
                }

                if (room.clientSecret == auth.clientSecret)
                {
                    _clientToRoom.Add(player, room.roomId);
                    RelayMetrics.Joined();
                }
                else if (room.hostSecret == auth.clientSecret && !_roomToHost.ContainsKey(room.roomId))
                {
                    _clientToRoom.Add(player, room.roomId);
                    _roomToHost.Add(room.roomId, player);
                    isHost = true;
                    RelayMetrics.Joined();
                }
                else
                {
                    SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATION_FAILED);
                    Console.Error.WriteLine("Authentication failed: secrets do not match");
                    return;
                }

                if (auth.nat)
                    _natCapable.Add(player.connId);
                if (auth.webRtcP2P && player.isUdp && HTTPRestAPI.SupportsWebRtcP2P(player.connId))
                    _webRtcP2PPeers.Add(player.connId, new WebRtcP2PPeer());

                if (!isHost && !_roomToHost.ContainsKey(room.roomId))
                    awaitingHost = _awaitingHost.Add(player);

                if (!_roomToClients.TryGetValue(room.roomId, out var list))
                {
                    _roomToClients.Add(room.roomId, [player]);
                    Lobby.UpdateRoomPlayerCount(room.roomId, 1);
                }
                else
                {
                    hadExistingClients = true;
                    if (isHost)
                    {
                        existingClients = new List<PlayerInfo>();
                        waitingClients = new List<PlayerInfo>();
                        foreach (var client in list)
                            (_awaitingHost.Remove(client) ? waitingClients : existingClients).Add(client);
                    }
                    list.Add(player);
                    Lobby.UpdateRoomPlayerCount(room.roomId, list.Count);
                }

                if (!isHost && !awaitingHost) awaitingWebRtcP2P = TryStartWebRtcP2P(room.roomId, player);
            }

            if (awaitingWebRtcP2P || awaitingHost) return;

            // A client just joined — if both it and the host support NAT punch, introduce them
            // so they can attempt a direct P2P link.
            //
            // Ordering matters on BOTH sides:
            //  - To the host, SERVER_NAT_INTRODUCE is sent BEFORE SERVER_CLIENT_CONNECTED so the
            //    host learns a punch is pending before it decides how to route that connection.
            //  - To the client, it is sent BEFORE SERVER_AUTHENTICATED because once a client is
            //    "connected" its relay receive path treats every packet as unframed game data.
            // Both are reliable-ordered, so send-order == receive-order.
            //
            // A client that authenticates before the host is held without
            // SERVER_AUTHENTICATED and goes through this same sequence once the host arrives.
            if (!isHost)
                TryStartNatIntroduce(room.roomId, player);

            // Send notifications outside the lock
            if (hadExistingClients)
            {
                if (isHost)
                {
                    if (existingClients is { Count: > 0 })
                        SendClientsConnected(room.roomId, existingClients);
                }
                else SendClientsConnected(room.roomId, player);
            }

            if (isHost)
            {
                lock (_transportLock)
                {
                    SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATED);
                    if (_connToUDP.ContainsKey(player.connId) &&
                        _roomToHost.TryGetValue(room.roomId, out var currentHost) && currentHost == player &&
                        _webRtcP2PPeers.TryGetValue(player.connId, out var peer))
                        peer.HostReady = true;
                }

                if (waitingClients != null)
                {
                    foreach (var client in waitingClients)
                        AdmitWaitingClient(room.roomId, client);
                }
            }
            else SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATED);
        }
        catch(Exception e)
        {
            SendSingleCode(player, SERVER_PACKET_TYPE.SERVER_AUTHENTICATION_FAILED);
            Console.Error.WriteLine($"Authentication failed (exception): {e.Message}\n{e.StackTrace}");
        }
    }

    /// <summary>
    /// A host secret arriving while the room already has a host means that host reconnected and its
    /// old link has not timed out yet. Drop the old link and its clients, as if the host had left.
    /// </summary>
    static void ReleaseHostReconnectingWith(PlayerInfo player, ClientAuthenticate auth)
    {
        PlayerInfo staleHost;
        List<PlayerInfo>? clients;

        lock (_transportLock)
        {
            if (RelayDeployment.Retired || !_connToUDP.ContainsKey(player.connId) ||
                string.IsNullOrWhiteSpace(auth.roomName) || string.IsNullOrWhiteSpace(auth.clientSecret) ||
                !Lobby.TryGetRoom(auth.roomName, out var room) || room == null || room.hostSecret != auth.clientSecret ||
                !_roomToHost.Remove(room.roomId, out staleHost))
                return;

            _clientToRoom.Remove(staleHost);
            if (_roomToClients.Remove(room.roomId, out clients))
            {
                clients.Remove(staleHost);
                foreach (var client in clients)
                {
                    _clientToRoom.Remove(client);
                    _awaitingHost.Remove(client);
                }
            }

            Lobby.UpdateRoomPlayerCount(room.roomId, 0);
        }

        KickPlayer(staleHost);
        if (clients != null)
        {
            foreach (var client in clients)
                KickPlayer(client);
        }
    }

    static void AdmitWaitingClient(ulong roomId, PlayerInfo client)
    {
        lock (_transportLock)
        {
            if (!_clientToRoom.TryGetValue(client, out var clientRoom) || clientRoom != roomId ||
                TryStartWebRtcP2P(roomId, client))
                return;

            TryStartNatIntroduce(roomId, client);
            SendClientsConnected(roomId, client);
            SendSingleCode(client, SERVER_PACKET_TYPE.SERVER_AUTHENTICATED);
        }
    }

    /// <summary>
    /// If the host and the freshly-joined client both support NAT punch and are both on
    /// UDP V2, send each a SERVER_NAT_INTRODUCE with a shared token. They will each ask the
    /// relay (acting as mediator) to introduce them, then attempt a direct P2P connection.
    /// </summary>
    static void TryStartNatIntroduce(ulong roomId, PlayerInfo client)
    {
        PlayerInfo host;
        lock (_transportLock)
        {
            if (!_roomToHost.TryGetValue(roomId, out host))
                return;

            if (!_natCapable.Contains(host.connId) || !_natCapable.Contains(client.connId))
                return;
        }

        // NAT hole-punching only works between two real UDP V2 sockets
        // (WebSocket peers and the older V1 server cannot punch).
        if (!host.isUdp || !client.isUdp)
            return;

        if (!HTTPRestAPI.IsUdpV2(host.connId) || !HTTPRestAPI.IsUdpV2(client.connId))
            return;

        // Token must be identical on both sides. It ENDS with the client connId so the
        // host can map the resulting P2P peer back to the correct relay connection
        // (the host parses the segment after the last '_').
        //
        // The random middle segment is a security boundary, not decoration: this token
        // also serves as the P2P connection-accept key on the host. roomId is a
        // sequential counter, so a "roomId_connId" token would be far easier to guess and
        // would let an attacker pair with / connect to the host in place of the real peer.
        var token = $"{roomId}_{Guid.NewGuid():N}_{client.connId}";
        IssueNatToken(token, host.connId, client.connId);
        SendNatIntroduce(host, token);
        SendNatIntroduce(client, token);
    }

    // NAT tokens the relay handed out, with the two connections that may use them. The UDP server introduces only
    // these (UdpServerCallbacks.NatIntroductionPeers). Clients ask within seconds; a minute covers retries.
    static readonly Dictionary<string, (int host, int client, DateTime expiresAt)> _natTokens = new();
    static readonly TimeSpan NatTokenLifetime = TimeSpan.FromSeconds(60);

    static void IssueNatToken(string token, int host, int client)
    {
        var now = DateTime.UtcNow;
        lock (_natTokens)
        {
            if (_natTokens.Count >= 256)
            {
                foreach (var expired in _natTokens.Where(entry => entry.Value.expiresAt <= now).Select(entry => entry.Key).ToList())
                    _natTokens.Remove(expired);
            }
            _natTokens[token] = (host, client, now + NatTokenLifetime);
        }
    }

    internal static (int first, int second)? NatIntroductionPeers(string token)
    {
        lock (_natTokens)
        {
            if (!_natTokens.TryGetValue(token, out var issued))
                return null;
            if (issued.expiresAt > DateTime.UtcNow)
                return (issued.host, issued.client);
            _natTokens.Remove(token);
            return null;
        }
    }

    static void SendNatIntroduce(PlayerInfo player, string token)
    {
        _writer.Reset();
        _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_NAT_INTRODUCE);

        var tokenBytes = Encoding.UTF8.GetBytes(token);
        _writer.Put(tokenBytes, 0, tokenBytes.Length);

        var segment = _writer.AsReadOnlySpan();
        HTTPRestAPI.GetUdpServerForConnection(player.connId)?.SendOne(player.connId, segment, RELIABLE_ORDERED);
    }

    static void SendSingleCode(PlayerInfo player, SERVER_PACKET_TYPE type)
    {
        _writer.Reset();
        _writer.Put((byte)type);

        var segment = _writer.AsReadOnlySpan();

        if (player.isUdp)
            HTTPRestAPI.GetUdpServerForConnection(player.connId)?.SendOne(player.connId, segment, RELIABLE_ORDERED);
        else HTTPRestAPI.webServer?.SendOne(player.connId, segment);
    }

    static void SendClientsConnected(ulong roomId, List<PlayerInfo> connected)
    {
        PlayerInfo connId;
        lock (_transportLock)
        {
            if (!_roomToHost.TryGetValue(roomId, out connId))
                return;
        }

        _writer.Reset();
        _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_CLIENT_CONNECTED);

        for (int i = 0; i < connected.Count; i++)
        {
            var player = connected[i];
            _writer.Put(player.connId);
        }

        var segment = _writer.AsReadOnlySpan();
        if (connId.isUdp)
             HTTPRestAPI.GetUdpServerForConnection(connId.connId)?.SendOne(connId.connId, segment, RELIABLE_ORDERED);
        else HTTPRestAPI.webServer?.SendOne(connId.connId, segment);
    }

    static void SendClientsConnected(ulong roomId, PlayerInfo connected)
    {
        PlayerInfo connId;
        lock (_transportLock)
        {
            if (!_roomToHost.TryGetValue(roomId, out connId))
                return;
        }

        _writer.Reset();
        _writer.Put((byte)SERVER_PACKET_TYPE.SERVER_CLIENT_CONNECTED);
        _writer.Put(connected.connId);

        var segment = _writer.AsReadOnlySpan();
        if (connId.isUdp)
            HTTPRestAPI.GetUdpServerForConnection(connId.connId)?.SendOne(connId.connId, segment, RELIABLE_ORDERED);
        else HTTPRestAPI.webServer?.SendOne(connId.connId, segment);
    }
}
