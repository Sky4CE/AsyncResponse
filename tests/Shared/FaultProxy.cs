using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace AsyncResponse.Conformance;

/// <summary>
/// A TCP relay between a client library and a real server that can fail on cue: drop every connection
/// and refuse new ones (<see cref="Cut"/>), or let connections go silent without closing them, as a
/// firewall or a vanished host does (<see cref="Freeze"/>, <see cref="FreezeNext"/>). It can also be the
/// address that leads to another server after a failover (<see cref="MoveTo"/>).
/// <para>
/// The real servers of the container batches never fail by themselves, and a fake client fails the way
/// its author expects. This gives a test a real client library, a real server and an outage of its own,
/// without touching the container every other test of the batch uses. Point the client's connection
/// string at <see cref="Host"/> and <see cref="Port"/>; for a client that follows the server's own
/// addresses (a replica set, a cluster) force a direct connection.
/// </para>
/// </summary>
internal sealed class FaultProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly ConcurrentDictionary<Relay, byte> _relays = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _accepting;
    private volatile Target _target;
    private volatile bool _cut;
    private volatile bool _frozen;
    private byte[]? _freezeOn;
    private int _accepted;

    /// <summary>Starts relaying to <paramref name="targetHost"/>:<paramref name="targetPort"/>.</summary>
    public FaultProxy(string targetHost, int targetPort)
    {
        _target = new Target(targetHost, targetPort);
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _accepting = AcceptAsync();
    }

    /// <summary>The address to connect to.</summary>
    public string Host => "127.0.0.1";

    /// <summary>The port to connect to; it stays the same for the proxy's whole life.</summary>
    public int Port { get; }

    /// <summary>Connections accepted so far, refused ones included.</summary>
    public int Accepted => Volatile.Read(ref _accepted);

    /// <summary>Resets every open connection and refuses new ones, like a server that is down, until <see cref="Restore"/>.</summary>
    public void Cut()
    {
        _cut = true;
        foreach (var relay in _relays.Keys)
            relay.Reset();
    }

    /// <summary>
    /// From now on nothing passes on any connection, open or new, and none is closed: neither side
    /// learns anything. Ends with <see cref="Restore"/>, for new connections only — a connection that
    /// was silent stays dead, as it does behind a firewall that forgot it.
    /// </summary>
    public void Freeze()
    {
        _frozen = true;
        foreach (var relay in _relays.Keys)
            relay.Frozen = true;
    }

    /// <summary>
    /// Silences the next connection on which the client sends <paramref name="trigger"/> (ASCII, inside
    /// one packet), at that packet: the server never sees the command. Every other connection goes on.
    /// </summary>
    public void FreezeNext(string trigger) => Volatile.Write(ref _freezeOn, Encoding.ASCII.GetBytes(trigger));

    /// <summary>Whether the connection <see cref="FreezeNext"/> waits for has not come yet.</summary>
    public bool FreezePending => Volatile.Read(ref _freezeOn) is not null;

    /// <summary>
    /// The address leads to another server from now on, as a DNS name or a cluster endpoint does after a
    /// failover: new connections go there, and the open ones stay with the server they have reached.
    /// </summary>
    public void MoveTo(string targetHost, int targetPort) => _target = new Target(targetHost, targetPort);

    /// <summary>The server is reachable again: new connections are relayed.</summary>
    public void Restore()
    {
        _frozen = false;
        _cut = false;
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
                Interlocked.Increment(ref _accepted);
                var relay = new Relay(this, client) { Frozen = _frozen };
                _relays[relay] = 0;
                // Asked after the relay is listed, so a cut that comes now finds it there.
                if (_cut)
                {
                    relay.Reset();
                    _relays.TryRemove(relay, out _);
                    continue;
                }

                _ = relay.RunAsync();
            }
        }
        catch (Exception) when (_stop.IsCancellationRequested)
        {
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        await _accepting.ConfigureAwait(false);
        foreach (var relay in _relays.Keys)
            relay.Reset();
    }

    private sealed record Target(string Host, int Port);

    private sealed class Relay(FaultProxy owner, TcpClient client)
    {
        private readonly TcpClient _server = new() { NoDelay = true };

        public volatile bool Frozen;

        public async Task RunAsync()
        {
            try
            {
                client.NoDelay = true;
                var target = owner._target;
                if (!Frozen)
                    await _server.ConnectAsync(target.Host, target.Port, owner._stop.Token).ConfigureAwait(false);

                await Task.WhenAny(
                    PumpAsync(client, _server, fromClient: true),
                    _server.Connected ? PumpAsync(_server, client, fromClient: false) : Task.Delay(Timeout.InfiniteTimeSpan, owner._stop.Token)).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The server is not reachable, or the test is over.
            }
            finally
            {
                owner._relays.TryRemove(this, out _);
                client.Dispose();
                _server.Dispose();
            }
        }

        private async Task PumpAsync(TcpClient from, TcpClient to, bool fromClient)
        {
            var buffer = new byte[64 * 1024];
            try
            {
                while (true)
                {
                    var read = await from.GetStream().ReadAsync(buffer, owner._stop.Token).ConfigureAwait(false);
                    if (read == 0)
                    {
                        // A silent connection hides the server's goodbye too; only the client's own ends it.
                        if (Frozen && !fromClient)
                            await Task.Delay(Timeout.InfiniteTimeSpan, owner._stop.Token).ConfigureAwait(false);
                        return;
                    }

                    if (fromClient
                        && Volatile.Read(ref owner._freezeOn) is { } trigger
                        && buffer.AsSpan(0, read).IndexOf(trigger) >= 0
                        && Interlocked.CompareExchange(ref owner._freezeOn, null, trigger) == trigger)
                    {
                        Frozen = true;
                    }

                    if (!Frozen)
                        await to.GetStream().WriteAsync(buffer.AsMemory(0, read), owner._stop.Token).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // Reset, or the test is over.
            }
        }

        /// <summary>Closes both sides with a reset, so what was in flight is lost as well.</summary>
        public void Reset()
        {
            foreach (var side in (TcpClient[])[client, _server])
            {
                try
                {
                    side.LingerState = new LingerOption(true, 0);
                }
                catch (Exception)
                {
                    // Not connected yet, or closed already.
                }

                side.Dispose();
            }
        }
    }
}
