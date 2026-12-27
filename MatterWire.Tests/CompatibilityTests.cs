using Xunit;

namespace MatterWire.Tests;

/// <summary>The version pin: what MatterWire says about servers older, newer, or out of reach of the schema it was written for.</summary>
public sealed class CompatibilityTests
{
    private static ServerInfo Info(int schema, int minSupported = 11, string sdk = "matter-server/1.6.2 (matter.js/0.18.2)") =>
        new() { SchemaVersion = schema, MinSupportedSchemaVersion = minSupported, SdkVersion = sdk };

    [Fact]
    public void The_schema_written_for_is_ok()
    {
        var check = SchemaCompatibility.Check(Info(SchemaCompatibility.WrittenFor));
        Assert.Equal(SchemaCompatibilityLevel.Ok, check.Level);
        Assert.True(check.IsUsable);
        Assert.False(check.IsWarning);
    }

    [Fact]
    public void A_newer_server_is_usable_with_a_warning()
    {
        var check = SchemaCompatibility.Check(Info(SchemaCompatibility.WrittenFor + 1));
        Assert.Equal(SchemaCompatibilityLevel.Newer, check.Level);
        Assert.True(check.IsUsable);
        Assert.True(check.IsWarning);
        Assert.Contains("changelog", check.Message);
    }

    [Fact]
    public void An_older_server_without_error_details_is_usable_with_a_warning()
    {
        var check = SchemaCompatibility.Check(Info(SchemaCompatibility.FullFeaturesFrom - 1));
        Assert.Equal(SchemaCompatibilityLevel.Older, check.Level);
        Assert.True(check.IsUsable);
    }

    [Fact]
    public void A_server_that_dropped_our_schema_is_incompatible()
    {
        var check = SchemaCompatibility.Check(Info(SchemaCompatibility.WrittenFor + 3, minSupported: SchemaCompatibility.WrittenFor + 1));
        Assert.Equal(SchemaCompatibilityLevel.Incompatible, check.Level);
        Assert.False(check.IsUsable);
        Assert.Contains("update MatterWire", check.Message);
    }

    [Fact]
    public void A_server_below_the_documented_api_is_incompatible()
    {
        var check = SchemaCompatibility.Check(Info(SchemaCompatibility.Minimum - 1, minSupported: 1));
        Assert.Equal(SchemaCompatibilityLevel.Incompatible, check.Level);
        Assert.Contains("Update matterjs-server", check.Message);
    }

    [Theory]
    [InlineData("matter-server/1.6.2 (matter.js/0.18.2)", "1.6.2", "0.18.2", true)]
    [InlineData("matter-server/1.7.0 (matter.js/0.19.0)", "1.7.0", "0.19.0", false)]
    [InlineData("matter-server/1.6.3-alpha.0-20261224-e1048ca (matter.js/0.18.2)", "1.6.3-alpha.0-20261224-e1048ca", "0.18.2", true)]
    [InlineData("8.1.2", "8.1.2", null, false)]
    [InlineData("", null, null, false)]
    public void Server_versions_parse_from_sdk_version(string sdk, string? server, string? js, bool testedLine)
    {
        var v = ServerVersions.Parse(sdk);
        Assert.Equal(server, v.Server);
        Assert.Equal(js, v.MatterJs);
        Assert.Equal(testedLine, v.IsTestedLine);
    }

    [Fact]
    public async Task The_client_exposes_the_check_after_connect()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        Assert.NotNull(s.Client.Compatibility);
        Assert.Equal(SchemaCompatibilityLevel.Ok, s.Client.Compatibility!.Level);
        Assert.Equal("1.4.0", s.Client.Versions!.Server);
    }
}
