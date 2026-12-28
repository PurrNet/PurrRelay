using System.Net;
using System.Runtime.CompilerServices;
using WatsonWebserver;

namespace PurrLay;

/// <summary>Supervise the HTTP listener independently of the rooms, transports and registration.</summary>
internal static class RelayHttpServer
{
    // Watson's Start() discards the accept task. It can finish even with IsListening still
    // true. StartAsync binds synchronously and returns that task, including on Linux.
    internal static Task Start(Func<Webserver> create, int? loopbackPort, CancellationToken stop = default,
        TimeSpan? interval = null)
    {
        var first = Bind(create);
        return Supervise(first, create, loopbackPort, interval ?? TimeSpan.FromSeconds(5), stop);
    }

    /// <summary>
    /// Answer a ping and keep its connection open. Games time a warm ping to compare regions and to match
    /// players, and Watson 6 ends the connection after every answer whatever its settings say. Each ping then
    /// also paid for a new TCP and TLS connection and read about three times the real latency.
    /// </summary>
    internal static void AnswerPing(HttpResponse ping, PurrBalancer.ApiResponse answer)
    {
        var response = Listener(ping);
        response.StatusCode = (int)answer.status;
        response.ContentType = answer.contentType;
        response.Headers["Access-Control-Allow-Origin"] = "*";
        response.Headers["Access-Control-Allow-Methods"] = "*";
        response.Headers["Access-Control-Allow-Headers"] = "*";
        response.Headers["Access-Control-Allow-Credentials"] = "true";
        response.Headers["Cache-Control"] = "no-cache";
        response.KeepAlive = true;
        response.Close(answer.data, willBlock: false);
    }

    // Watson does not expose the listener's response. A Watson that renames the field fails PingsShareOneConnection.
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_Response")]
    static extern ref HttpListenerResponse Listener(HttpResponse response);

    static (Webserver Server, Task Accept) Bind(Func<Webserver> create)
    {
        var server = create();
        server.Events.ExceptionEncountered += (_, e) =>
            Console.Error.WriteLine($"Relay HTTP error: {e.Exception.GetType().Name}");
        try { return (server, server.StartAsync()); }
        catch { server.Dispose(); throw; }
    }

    static async Task Supervise((Webserver Server, Task Accept) current, Func<Webserver> create,
        int? port, TimeSpan interval, CancellationToken stop)
    {
        using var client = new HttpClient(new SocketsHttpHandler { UseProxy = false, AllowAutoRedirect = false })
        {
            Timeout = TimeSpan.FromSeconds(2)
        };
        // A kept connection still answers after the listener stops accepting new ones.
        client.DefaultRequestHeaders.ConnectionClose = true;
        while (true)
        {
            using (current.Server)
            {
                try
                {
                    if (port is int localPort)
                    {
                        var misses = 0;
                        while (await Task.WhenAny(current.Accept, Task.Delay(interval, stop)) != current.Accept)
                        {
                            if (stop.IsCancellationRequested) return;
                            if (await Ping(client, localPort, stop)) misses = 0;
                            else if (++misses == 3) break;
                        }
                    }
                    if (port == null || current.Accept.IsCompleted)
                    {
                        await current.Accept.WaitAsync(stop);
                        Console.Error.WriteLine("Relay HTTP accept loop exited.");
                    }
                    else Console.Error.WriteLine("Relay HTTP missed three loopback pings.");
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
                catch (Exception e) { Console.Error.WriteLine($"Relay HTTP stopped: {e.GetType().Name}"); }
            }

            // A transient bind failure must never tear down a game. Only this loop owns the port.
            var delay = TimeSpan.FromSeconds(1);
            while (true)
            {
                try { await Task.Delay(delay, stop); }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
                try
                {
                    current = Bind(create);
                    Console.Error.WriteLine("Relay HTTP listener restarted.");
                    break;
                }
                catch (Exception e)
                {
                    Console.Error.WriteLine($"Relay HTTP rebind failed: {e.GetType().Name}");
                    delay = TimeSpan.FromSeconds(Math.Min(10, delay.TotalSeconds * 2));
                }
            }
        }
    }

    static async Task<bool> Ping(HttpClient client, int port, CancellationToken stop)
    {
        try
        {
            using var reply = await client.GetAsync($"http://127.0.0.1:{port}/ping", stop);
            return reply.StatusCode == HttpStatusCode.OK;
        }
        catch (HttpRequestException) { return false; }
        catch (OperationCanceledException) when (!stop.IsCancellationRequested) { return false; }
    }
}
