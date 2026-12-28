using PurrBalancer;

namespace PurrLay;

/// <summary>
/// <c>RELAY_LISTEN_LOOPBACK=true</c> binds every game listener (UDP V1, UDP V2, WebSockets) to loopback only:
/// nothing off the machine can reach it. Unset, they bind to all interfaces, or to Fly's UDP addresses. The UDP plugins
/// (separate assemblies) read the same variable from the process environment.
/// </summary>
public static class ListenAddress
{
    public static bool LoopbackOnly =>
        string.Equals(Env.TryGetValueOrDefault("RELAY_LISTEN_LOOPBACK", "false"), "true", StringComparison.OrdinalIgnoreCase);
}
