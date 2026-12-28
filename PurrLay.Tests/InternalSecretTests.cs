using Xunit;

namespace PurrLay.Tests;

public sealed class InternalSecretTests
{
    /// <summary>The relay's HTTP API is public: a failed request must not hand out the relay's stack trace.</summary>
    [Fact]
    public void AFailedRequestTellsTheCallerOnlyWhatWentWrong()
    {
        Exception thrown;
        try { throw new InvalidOperationException("Missing name"); }
        catch (Exception e) { thrown = e; }

        var message = Program.PublicErrorMessage(thrown);

        Assert.Equal("Missing name", message);
    }

    /// <summary>
    /// Without `SECRET` the relay used the well-known secret "PURRNET": anyone could then create rooms on it, read
    /// join details and drive migrations. On Fly that is refused; locally (tests) it stays.
    /// </summary>
    [Fact]
    public void ARelayOnFlyRefusesToStartWithoutASecret()
    {
        Assert.Throws<InvalidOperationException>(() => Program.ResolveInternalSecret(null, onFly: true));
        Assert.Throws<InvalidOperationException>(() => Program.ResolveInternalSecret("", onFly: true));
        Assert.Throws<InvalidOperationException>(() => Program.ResolveInternalSecret("PURRNET", onFly: true));
        Assert.Equal("s3cret", Program.ResolveInternalSecret("s3cret", onFly: true));
        Assert.Equal("PURRNET", Program.ResolveInternalSecret(null, onFly: false));
    }
}
