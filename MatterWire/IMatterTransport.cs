using System.Net.WebSockets;
using System.Text;
using System.Threading.Channels;

namespace MatterWire;

/// <summary>
/// The socket under <see cref="MatterServerClient"/>: text frames in, text frames out. <see cref="ClientWebSocketTransport"/>
/// is the real one; <see cref="InMemoryMatterTransport"/> lets a test or a demo play the server without a network.
/// </summary>
public interface IMatterTransport : IAsyncDisposable
{
    Task ConnectAsync(Uri url, CancellationToken ct);

    Task SendAsync(string text, CancellationToken ct);

    /// <summary>The next complete text message, or null once the peer has closed.</summary>
    Task<string?> ReceiveAsync(CancellationToken ct);

    Task CloseAsync(CancellationToken ct);
}

/// <summary>
/// A <see cref="ClientWebSocket"/>, with fragmented frames reassembled and a keep-alive that notices a dead peer. A phone
/// suspends TCP without a FIN when the app goes to the background, and a server that loses power sends nothing either; with
/// pings every <see cref="DefaultKeepAliveInterval"/> and an unanswered-pong limit of <see cref="DefaultKeepAliveTimeout"/>
/// such a half-open socket faults <see cref="ReceiveAsync"/> within about 25 seconds instead of sitting "connected" until
/// the next send fails. matterjs-server (the ws library) answers pings on its own.
/// </summary>
public sealed class ClientWebSocketTransport : IMatterTransport
{
    public static readonly TimeSpan DefaultKeepAliveInterval = TimeSpan.FromSeconds(15);
    public static readonly TimeSpan DefaultKeepAliveTimeout = TimeSpan.FromSeconds(10);

    private readonly ClientWebSocket _socket = new();
    private readonly SemaphoreSlim _sendGate = new(1, 1);

    public ClientWebSocketTransport(TimeSpan? keepAliveInterval = null, TimeSpan? keepAliveTimeout = null)
    {
        _socket.Options.KeepAliveInterval = keepAliveInterval ?? DefaultKeepAliveInterval;
        _socket.Options.KeepAliveTimeout = keepAliveTimeout ?? DefaultKeepAliveTimeout;
    }

    public ClientWebSocket Socket => _socket;

    public Task ConnectAsync(Uri url, CancellationToken ct) => _socket.ConnectAsync(url, ct);

    public async Task SendAsync(string text, CancellationToken ct)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        await _sendGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await _socket.SendAsync(bytes, WebSocketMessageType.Text, endOfMessage: true, ct).ConfigureAwait(false);
        }
        finally
        {
            _sendGate.Release();
        }
    }

    public async Task<string?> ReceiveAsync(CancellationToken ct)
    {
        var buffer = new byte[16 * 1024];
        using var message = new MemoryStream();
        while (true)
        {
            // A WebSocketException (reset, premature close) propagates: the client records it as the reason for Disconnected,
            // so a status line can say why the socket died. Only a clean close frame is "null".
            var result = await _socket.ReceiveAsync(buffer, ct).ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Close)
                return null;
            message.Write(buffer, 0, result.Count);
            if (result.EndOfMessage)
                return Encoding.UTF8.GetString(message.GetBuffer(), 0, (int)message.Length);
        }
    }

    public async Task CloseAsync(CancellationToken ct)
    {
        if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
        {
            try
            {
                await _socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "bye", ct).ConfigureAwait(false);
            }
            catch (WebSocketException)
            {
                // Already gone; nothing to say.
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        _socket.Dispose();
        _sendGate.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Two channels standing in for a socket, for tests and demos. The test reads what the client sent from
/// <see cref="Sent"/> and pushes frames the "server" would send through <see cref="PushAsync"/>; <see cref="Complete"/>
/// plays a close.
/// </summary>
public sealed class InMemoryMatterTransport : IMatterTransport
{
    private readonly Channel<string> _toClient = Channel.CreateUnbounded<string>();
    private readonly Channel<string> _fromClient = Channel.CreateUnbounded<string>();

    public Uri? ConnectedTo { get; private set; }

    public bool IsClosed { get; private set; }

    /// <summary>Everything the client has sent, in order; a test awaits the next one with <see cref="NextSentAsync"/>.</summary>
    public ChannelReader<string> Sent => _fromClient.Reader;

    public async Task<string> NextSentAsync(CancellationToken ct = default) =>
        await _fromClient.Reader.ReadAsync(ct).ConfigureAwait(false);

    public ValueTask PushAsync(string frame, CancellationToken ct = default) => _toClient.Writer.WriteAsync(frame, ct);

    public void Complete() => _toClient.Writer.TryComplete();

    public Task ConnectAsync(Uri url, CancellationToken ct)
    {
        ConnectedTo = url;
        return Task.CompletedTask;
    }

    public Task SendAsync(string text, CancellationToken ct) => _fromClient.Writer.WriteAsync(text, ct).AsTask();

    public async Task<string?> ReceiveAsync(CancellationToken ct)
    {
        try
        {
            return await _toClient.Reader.ReadAsync(ct).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            return null;
        }
    }

    public Task CloseAsync(CancellationToken ct)
    {
        IsClosed = true;
        _toClient.Writer.TryComplete();
        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        IsClosed = true;
        _toClient.Writer.TryComplete();
        _fromClient.Writer.TryComplete();
        return ValueTask.CompletedTask;
    }
}
