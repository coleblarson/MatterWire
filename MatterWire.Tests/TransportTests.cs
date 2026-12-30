using System.Diagnostics;
using Xunit;

namespace MatterWire.Tests;

/// <summary>The socket under the client: a dead peer must be noticed (keep-alive) and must not hold a dispose hostage (bounded close).</summary>
public sealed class TransportTests
{
    [Fact]
    public async Task The_web_socket_transport_pings_and_gives_up_on_a_silent_peer()
    {
        await using var transport = new ClientWebSocketTransport();
        Assert.Equal(TimeSpan.FromSeconds(15), transport.Socket.Options.KeepAliveInterval);
        Assert.Equal(TimeSpan.FromSeconds(10), transport.Socket.Options.KeepAliveTimeout);

        await using var custom = new ClientWebSocketTransport(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(3));
        Assert.Equal(TimeSpan.FromSeconds(5), custom.Socket.Options.KeepAliveInterval);
        Assert.Equal(TimeSpan.FromSeconds(3), custom.Socket.Options.KeepAliveTimeout);
    }

    [Fact]
    public async Task Disposing_a_client_whose_peer_never_answers_the_close_returns_within_the_bound()
    {
        // A phone's suspended socket or a server that lost power: the close frame goes nowhere and the receive never returns.
        // The client must still be disposable in about CloseTimeout, or a reconnect loop would hang on TCP's own timeouts.
        var transport = new HalfOpenTransport();
        var client = new MatterServerClient(new Uri("ws://test:5580/ws"), transport);
        var connect = client.ConnectAsync();
        await transport.ServerInfo.Task;   // the receive loop is up and parked

        var sw = Stopwatch.StartNew();
        await client.DisposeAsync();
        sw.Stop();

        Assert.True(sw.Elapsed < MatterServerClient.CloseTimeout * 2 + TimeSpan.FromSeconds(1), $"dispose took {sw.Elapsed}");
        Assert.True(transport.CloseWasCancelled);
        await Assert.ThrowsAnyAsync<Exception>(() => connect);
    }

    /// <summary>Connects, then never delivers or closes anything: ReceiveAsync parks until cancelled, CloseAsync parks until cancelled.</summary>
    private sealed class HalfOpenTransport : IMatterTransport
    {
        public TaskCompletionSource ServerInfo { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool CloseWasCancelled { get; private set; }

        public Task ConnectAsync(Uri url, CancellationToken ct) => Task.CompletedTask;

        public Task SendAsync(string text, CancellationToken ct) => Task.CompletedTask;

        public async Task<string?> ReceiveAsync(CancellationToken ct)
        {
            ServerInfo.TrySetResult();
            await Task.Delay(Timeout.Infinite, ct);
            return null;
        }

        public async Task CloseAsync(CancellationToken ct)
        {
            try
            {
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException)
            {
                CloseWasCancelled = true;
                throw;
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
