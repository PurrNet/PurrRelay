using Xunit;

namespace PurrLay.Tests;

/// <summary>
/// A pipe client addresses its peer by connection id alone, so sequential ids let anyone guess the ids of other
/// clients and push data into their pipes. Ids are random (positive, unique while connected).
/// </summary>
public sealed class ConnectionIdTests
{
    [Fact]
    public void ConnectionIdsCannotBeGuessedFromYourOwn()
    {
        var callbacks = HTTPRestAPI.CreateCallbacks(1);
        var players = Enumerable.Range(0, 20).Select(_ => new PlayerInfo(callbacks.ReserveConnId(true), true)).ToList();
        try
        {
            var ids = players.Select(player => player.connId).ToList();
            Assert.All(ids, id => Assert.True(id > 0));
            Assert.Equal(ids.Count, ids.Distinct().Count());
            var adjacent = ids.Zip(ids.Skip(1)).Count(pair => Math.Abs((long)pair.Second - pair.First) <= 16);
            Assert.True(adjacent <= 1, $"{adjacent} of 19 consecutive connection ids were within 16 of each other");
        }
        finally
        {
            foreach (var player in players) callbacks.OnClientLeft(player);
        }
    }
}
