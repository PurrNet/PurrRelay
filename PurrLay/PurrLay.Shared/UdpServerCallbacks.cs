namespace PurrLay;

/// <summary>
/// Callbacks that a UDP server implementation uses to communicate with the transport layer.
/// Avoids circular project references between UDP implementations and the main server.
/// </summary>
public class UdpServerCallbacks
{
    /// <summary>
    /// Reserve a global connection ID, or return zero when the relay has retired.
    /// </summary>
    public required Func<bool, int> ReserveConnId { get; init; }

    /// <summary>
    /// Called when a client disconnects.
    /// </summary>
    public required Action<PlayerInfo> OnClientLeft { get; init; }

    /// <summary>
    /// Called when data is received from a client.
    /// </summary>
    public required Action<PlayerInfo, ArraySegment<byte>> OnDataReceived { get; init; }

    /// <summary>
    /// The two connections the relay told to punch with this NAT token, or null for a token it never issued (or
    /// one that expired). The UDP server introduces only requests that carry an issued token and come from one of
    /// those two connections. Unset = no introductions at all.
    /// </summary>
    public Func<string, (int first, int second)?>? NatIntroductionPeers { get; init; }
}
