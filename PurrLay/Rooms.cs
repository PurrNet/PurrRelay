using System.Threading;
using PurrBalancer;

namespace PurrLay;

internal sealed class RoomInUseException() : Exception("Room already exists");

public class Room
{
    public string? name;
    public string? hostSecret;
    public string? clientSecret;
    public DateTime createdAt;
    public ulong roomId;
    public DateTime? emptySince; // When the room became empty (null if room has players)
    public int migrationGeneration;
    public string? migrationFencingToken;
    public string? migrationPromotedPlayerId;
    public DateTime? migrationClaimedAt;
    // One-use token the host hands to the player it nominates, so that player can claim while the host is
    // still connected (a graceful handoff).
    internal string? migrationAuthorizationToken;
    internal string? migrationAuthorizedPlayerId;
    internal DateTime migrationAuthorizationExpires;
    /// <summary>When a client last asked to take over and was refused, because the host still counted as connected.</summary>
    internal DateTime? takeoverRefusedAt;
    internal string instanceId = Guid.NewGuid().ToString("N");
    /// <summary>
    /// The instances this one replaces that the balancer may still have, oldest first. Several only when registrations
    /// got no answer; empty once this one's did.
    /// </summary>
    internal string[] predecessors = [];
    internal bool registered;
    internal bool registrationInProgress;
    internal bool removed;
    internal bool removalInProgress;
    internal long countSequence;
    internal string region = "";
    /// <summary>The balancer may have forgotten this room: see <see cref="Lobby.RegisterRoomsAgain"/>.</summary>
    internal bool forgotten;
}

public readonly struct MigrationRoomSnapshot
{
    public readonly string? name;
    public readonly string? hostSecret;
    public readonly string? clientSecret;
    public readonly ulong roomId;
    public readonly int generation;
    public readonly string? fencingToken;
    public readonly string? promotedPlayerId;
    public readonly DateTime? claimedAt;

    public MigrationRoomSnapshot(Room room)
    {
        name = room.name;
        hostSecret = room.hostSecret;
        clientSecret = room.clientSecret;
        roomId = room.roomId;
        generation = room.migrationGeneration;
        fencingToken = room.migrationFencingToken;
        promotedPlayerId = room.migrationPromotedPlayerId;
        claimedAt = room.migrationClaimedAt;
    }
}

/// <summary>A migration claim the relay refuses for a reason the caller can act on.</summary>
public sealed class MigrationClaimRejectedException(string code, string message, int generation) : Exception(message)
{
    public string Code { get; } = code;

    /// <summary>The room's migration generation when the request was refused.</summary>
    public int Generation { get; } = generation;
}

public static class Lobby
{
    internal static readonly TimeSpan MigrationAuthorizationLifetime = TimeSpan.FromSeconds(60);
    static readonly TimeSpan TakeoverPatience = TimeSpan.FromSeconds(20);

    static readonly Dictionary<string, Room> _room = new();
    static readonly Dictionary<ulong, string> _roomIdToName = new();
    internal static readonly object SyncRoot = new();
    static readonly object _roomLock = SyncRoot;

    static int _roomIdCounter;

    static string NewSecret() => Guid.NewGuid().ToString().Replace("-", "");

    internal static (int Rooms, int PendingAllocations) GetDeploymentCounts()
    {
        lock (_roomLock)
            return (_room.Values.Count(room => !room.removed), _room.Values.Count(room => room.registrationInProgress));
    }

    /// <summary>
    /// Executes an async task in a fire-and-forget manner, logging any exceptions.
    /// </summary>
    static void FireAndForget(Task task, string operationName)
    {
        _ = Task.Run(async () =>
        {
            try
            {
                await task;
            }
            catch (Exception e)
            {
                await Console.Error.WriteLineAsync($"Error in fire-and-forget operation '{operationName}': {e.Message}\n{e.StackTrace}");
            }
        });
    }

    public static async Task<string> CreateRoom(string region, string name)
    {
        Room room;
        List<PlayerInfo>? evicted = null;
        lock (_roomLock)
        {
            if (RelayDeployment.Draining) throw new RelayDrainingException();
            if (_room.TryGetValue(name, out var existing))
            {
                if (existing.registrationInProgress)
                    throw new Exception("Room creation already in progress");

                if (Transport.HasAdmittedPlayers(existing.roomId))
                    throw new RoomInUseException();
            }

            if (existing != null && !existing.registered && !existing.removed)
            {
                room = existing;
            }
            else
            {
                room = new Room
                {
                    name = name,
                    region = region,
                    hostSecret = NewSecret(),
                    clientSecret = NewSecret(),
                    createdAt = DateTime.UtcNow,
                    roomId = (ulong)Interlocked.Increment(ref _roomIdCounter) - 1,
                    emptySince = DateTime.UtcNow,
                    predecessors = existing == null ? [] : [.. existing.predecessors, existing.instanceId]
                };
                if (existing != null)
                {
                    // Over: ReportCount or RegisterRoomsAgain may still hold it
                    existing.registered = false;
                    existing.removed = true;
                    evicted = Transport.RemoveClientsAwaitingHost(existing.roomId);
                    Transport.RemoveEmptyRoomState(existing.roomId);
                    _roomIdToName.Remove(existing.roomId);
                }
                _room[name] = room;
                _roomIdToName.Add(room.roomId, name);
            }
            room.registrationInProgress = true;
        }

        if (evicted != null)
        {
            foreach (var client in evicted)
                Transport.KickPlayer(client);
        }

        try
        {
            // A registration names one predecessor. An older one the balancer may still have goes first.
            while (room.predecessors.Length > 1)
            {
                await HTTPRestAPI.unegisterRoom(name, room.predecessors[0]);
                room.predecessors = room.predecessors[1..];
            }

            await HTTPRestAPI.RegisterRoom(region, name, room.instanceId, room.predecessors.LastOrDefault());
            lock (_roomLock)
            {
                room.predecessors = [];
                room.registered = true;
                room.registrationInProgress = false;
                room.createdAt = DateTime.UtcNow;
                room.emptySince = room.createdAt;
            }
            Console.WriteLine($"Registered room {name}");
            return room.hostSecret!;
        }
        catch
        {
            lock (_roomLock)
                room.registrationInProgress = false;
            throw;
        }
    }

    public static MigrationRoomSnapshot ClaimMigration(
        string name,
        string claimSecret,
        string? promotedPlayerId,
        int? expectedGeneration)
    {
        ulong roomId;
        MigrationRoomSnapshot snapshot;

        lock (_roomLock)
        {
            if (!_room.TryGetValue(name, out var room) || !room.registered)
                throw new Exception("Room not found");

            var now = DateTime.UtcNow;
            bool byHost = string.Equals(room.hostSecret, claimSecret);
            bool byAuthorization = room.migrationAuthorizationToken != null &&
                                   string.Equals(room.migrationAuthorizationToken, claimSecret) &&
                                   now < room.migrationAuthorizationExpires &&
                                   (room.migrationAuthorizedPlayerId == null ||
                                    string.Equals(room.migrationAuthorizedPlayerId, promotedPlayerId));
            bool byClient = string.Equals(room.clientSecret, claimSecret);

            if (!byHost && !byAuthorization && !byClient)
                throw new MigrationClaimRejectedException("invalid_secret",
                    "Invalid migration secret: not a secret of this room, or an authorization that was used, expired or issued for another player",
                    room.migrationGeneration);

            // The client secret is handed to anyone who joins, so on its own it only claims a room whose host is
            // gone, or has been silent for too long. Taking over from a connected host needs the host secret or an
            // authorization from the host.
            if (!byHost && !byAuthorization && Transport.HasRoomHost(room.roomId) && !Transport.IsHostSilent(room.roomId))
            {
                room.takeoverRefusedAt = now;
                throw new MigrationClaimRejectedException("host_connected",
                    "The host of this room is still connected. A handoff needs an authorization from the host (/migration/authorize).",
                    room.migrationGeneration);
            }

            if (expectedGeneration.HasValue && room.migrationGeneration != expectedGeneration.Value)
                throw new MigrationClaimRejectedException("generation_mismatch",
                    $"Migration generation mismatch. Expected {expectedGeneration.Value}, current {room.migrationGeneration}",
                    room.migrationGeneration);

            room.hostSecret = NewSecret();
            room.clientSecret = NewSecret();
            room.createdAt = now;
            room.emptySince = now;
            room.migrationGeneration++;
            room.migrationFencingToken = NewSecret();
            room.migrationPromotedPlayerId = promotedPlayerId;
            room.migrationClaimedAt = now;
            room.migrationAuthorizationToken = null;
            room.migrationAuthorizedPlayerId = null;
            room.takeoverRefusedAt = null;

            roomId = room.roomId;
            snapshot = new MigrationRoomSnapshot(room);

            Transport.ReleaseRoomHostForMigration(roomId);

            if (!Transport.TryGetRoomPlayerCount(roomId, out _))
                UpdateRoomPlayerCount(roomId, 0);
        }

        return snapshot;
    }

    /// <summary>
    /// True while a player keeps asking to take this room over: its host is lost to them, but not yet to the relay.
    /// They ask every few seconds.
    /// </summary>
    internal static bool IsTakeoverWaiting(ulong roomId)
    {
        lock (_roomLock)
            return _roomIdToName.TryGetValue(roomId, out var name) && _room.TryGetValue(name, out var room) &&
                   room.takeoverRefusedAt is { } refusedAt && DateTime.UtcNow - refusedAt < TakeoverPatience;
    }

    /// <summary>The rooms a player was refused, because their host still counted as connected, and when.</summary>
    internal static List<(ulong RoomId, DateTime RefusedAt)> RefusedTakeovers()
    {
        var refused = new List<(ulong, DateTime)>();
        lock (_roomLock)
            foreach (var room in _room.Values)
                if (room.takeoverRefusedAt is { } refusedAt)
                    refused.Add((room.roomId, refusedAt));
        return refused;
    }

    /// <summary>
    /// The host of the room authorizes a handoff: the returned token lets <paramref name="promotedPlayerId"/> (any
    /// player when null) claim the room once, within <see cref="MigrationAuthorizationLifetime"/>, while the host is
    /// still connected. A new authorization replaces the previous one.
    /// </summary>
    public static (string token, int generation) AuthorizeMigration(string name, string hostSecret, string? promotedPlayerId)
    {
        lock (_roomLock)
        {
            if (!_room.TryGetValue(name, out var room) || !room.registered)
                throw new Exception("Room not found");

            if (string.IsNullOrEmpty(hostSecret) || !string.Equals(room.hostSecret, hostSecret))
                throw new MigrationClaimRejectedException("invalid_host_secret", "Invalid host secret", room.migrationGeneration);

            var token = NewSecret();
            room.migrationAuthorizationToken = token;
            room.migrationAuthorizedPlayerId = string.IsNullOrWhiteSpace(promotedPlayerId) ? null : promotedPlayerId;
            room.migrationAuthorizationExpires = DateTime.UtcNow + MigrationAuthorizationLifetime;
            return (token, room.migrationGeneration);
        }
    }

    public static bool TryGetRoom(string name, out Room? room)
    {
        lock (_roomLock)
        {
            if (_room.TryGetValue(name, out room) && room.registered)
                return true;
            room = null;
            return false;
        }
    }

    public static bool TryGetMigrationState(string name, out MigrationRoomSnapshot snapshot)
    {
        lock (_roomLock)
        {
            if (_room.TryGetValue(name, out var room) && room.registered)
            {
                snapshot = new MigrationRoomSnapshot(room);
                return true;
            }
        }

        snapshot = default;
        return false;
    }

    public static void UpdateRoomPlayerCount(ulong roomId, int newPlayerCount)
    {
        lock (_roomLock)
        {
            if (_roomIdToName.TryGetValue(roomId, out var name) && _room.TryGetValue(name, out var room) && room.registered)
            {
                Transport.TryGetRoomPlayerCount(roomId, out newPlayerCount);
                FireAndForget(ReportCount(room, newPlayerCount, ++room.countSequence),
                    $"updateConnectionCount for room '{name}'");

                // Track when room becomes empty
                if (newPlayerCount == 0)
                {
                    room.emptySince ??= DateTime.UtcNow;
                }
                else if (Transport.HasAdmittedPlayers(roomId))
                {
                    room.emptySince = null; // Room has players, clear empty timestamp
                }
            }
        }
    }

    static readonly TimeSpan CountRetryDelay = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Sends a room's player count until the balancer has it or a newer one replaces it. Only changes are sent, so a
    /// lost count would stay wrong until the next player comes or goes.
    /// </summary>
    static async Task ReportCount(Room room, int count, long sequence)
    {
        for (var attempt = 1;; attempt++)
        {
            try
            {
                await HTTPRestAPI.updateConnectionCount(room.name!, count, room.instanceId, sequence);
                return;
            }
            catch (Exception e) when (IsTransient(e))
            {
                if (attempt == 1)
                    await Console.Error.WriteLineAsync($"Player count of room '{room.name}' not delivered, retrying: {e.Message}");
            }

            await Task.Delay(CountRetryDelay);
            lock (_roomLock)
                if (room.removed || room.countSequence != sequence)
                    return;
        }
    }

    /// <summary>The balancer was not reached or could not answer; anything else is a refusal that a retry would repeat.</summary>
    static bool IsTransient(Exception e) => e is OperationCanceledException or IOException ||
        e is HttpRequestException { StatusCode: null or System.Net.HttpStatusCode.TooManyRequests or >= System.Net.HttpStatusCode.InternalServerError };

    /// <summary>The balancer may have lost every room of this relay: it removed the relay, or started without its state.</summary>
    internal static void MarkRoomsForgotten()
    {
        lock (_roomLock)
            foreach (var room in _room.Values)
                room.forgotten = true;
    }

    /// <summary>
    /// Registers the rooms marked by <see cref="MarkRoomsForgotten"/> that are still open, each followed by its player
    /// count. To a balancer that still has a room this changes nothing. A room that is not taken stays marked for the
    /// next run, after the next heartbeat: another relay's room may have its name until then. Never throws.
    /// </summary>
    internal static async Task RegisterRoomsAgain()
    {
        Room[] rooms;
        lock (_roomLock)
            rooms = _room.Values.Where(room => room.forgotten && room.registered).ToArray();
        if (rooms.Length == 0)
            return;

        int restored = 0, refused = 0;
        string? problem = null;
        var linkLost = false;
        await Parallel.ForEachAsync(rooms, new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (room, _) =>
        {
            if (Volatile.Read(ref linkLost))
                return;
            lock (_roomLock)
            {
                if (!room.registered)
                    return;
                // Before the call: a mark set while it is out must stay
                room.forgotten = false;
            }

            try
            {
                await HTTPRestAPI.RegisterRoom(room.region, room.name!, room.instanceId, again: true);
                UpdateRoomPlayerCount(room.roomId, 0);
                Interlocked.Increment(ref restored);
            }
            catch (Exception e)
            {
                lock (_roomLock)
                    room.forgotten = true;
                if (e is OperationCanceledException or HttpRequestException { StatusCode: null })
                    Volatile.Write(ref linkLost, true);
                Interlocked.Increment(ref refused);
                Volatile.Write(ref problem, e.Message);
            }
        });
        Console.WriteLine($"Registered {restored} room(s) again" +
                          (refused == 0 ? "" : $"; {refused} not taken, trying again after the next heartbeat: {problem}"));
    }

    public static void RemoveRoom(ulong roomId)
    {
        lock (_roomLock)
        {
            if (_roomIdToName.TryGetValue(roomId, out var name) && _room.TryGetValue(name, out var room) &&
                !room.registrationInProgress && !room.removalInProgress &&
                !Transport.TryGetRoomPlayerCount(roomId, out _))
            {
                room.registered = false;
                room.removed = true;
                room.removalInProgress = true;
                room.emptySince ??= DateTime.UtcNow;
                Transport.RemoveEmptyRoomState(roomId);
                FireAndForget(UnregisterRoom(room), $"unregisterRoom for room '{name}'");
            }
        }
    }

    static async Task UnregisterRoom(Room room)
    {
        try
        {
            await HTTPRestAPI.unegisterRoom(room.name!, room.instanceId);
            foreach (var predecessor in room.predecessors)
                await HTTPRestAPI.unegisterRoom(room.name!, predecessor);
            lock (_roomLock)
            {
                if (_room.TryGetValue(room.name!, out var current) && ReferenceEquals(current, room))
                {
                    _room.Remove(room.name!);
                    _roomIdToName.Remove(room.roomId);
                }
            }
        }
        finally
        {
            lock (_roomLock)
                room.removalInProgress = false;
        }
    }

    internal static int CleanupEmptyRooms(DateTime now, TimeSpan timeout)
    {
        var evicted = new List<PlayerInfo>();
        Room[] expired;
        lock (_roomLock)
        {
            expired = _room.Values.Where(room => !room.registrationInProgress && !room.removalInProgress &&
                (room.removed || room.emptySince.HasValue && now - room.emptySince.Value >= timeout) &&
                !Transport.HasAdmittedPlayers(room.roomId)).ToArray();

            foreach (var room in expired)
            {
                Console.WriteLine($"Removing empty room {room.name} (ID: {room.roomId})");
                evicted.AddRange(Transport.RemoveClientsAwaitingHost(room.roomId));
                RemoveRoom(room.roomId);
            }
        }

        foreach (var client in evicted)
            Transport.KickPlayer(client);
        return expired.Length;
    }

    public static async Task StartEmptyRoomCleanupTask()
    {
        // Default timeout: 5 minutes (300 seconds)
        // Can be configured via EMPTY_ROOM_TIMEOUT_SECONDS environment variable
        const int DEFAULT_TIMEOUT_SECONDS = 300;
        var timeoutSeconds = Env.TryGetIntOrDefault("EMPTY_ROOM_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS);
        var timeout = TimeSpan.FromSeconds(timeoutSeconds);

        // Check every 30 seconds
        const int CHECK_INTERVAL_SECONDS = 30;

        Console.WriteLine($"Empty room cleanup task started. Timeout: {timeoutSeconds} seconds, Check interval: {CHECK_INTERVAL_SECONDS} seconds");

        while (true)
        {
            try
            {
                await Task.Delay(CHECK_INTERVAL_SECONDS * 1000);

                CleanupEmptyRooms(DateTime.UtcNow, timeout);
            }
            catch (Exception e)
            {
                await Console.Error.WriteLineAsync($"Error in empty room cleanup task: {e.Message}\n{e.StackTrace}");
            }
        }
    }
}
