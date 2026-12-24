using AsyncResponse.Internal;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Globalization;
using System.Net;
using System.Text;

namespace AsyncResponse.Channels.Redis;

/// <summary>
/// The slice of a <c>CLUSTER NODES</c> reply the recovery scan and the liveness probe need: which
/// address each node is reachable at, and whether it owns slots as a primary. Parsed from the raw
/// reply — the text format is Redis's own wire contract — and not taken from the client's
/// <c>ClusterConfiguration</c>, which leaves out the nodes marked as failed and is as old as the client's
/// last look (see <see cref="FromClient"/>).
/// <para>
/// One line per node: <c>id ip:port@cport[,hostname[,field=value ...]] flags master-id ping pong epoch
/// link-state [slot ...]</c>. Redis 3 omits <c>@cport</c>; an IPv6 address carries colons of its own, so
/// the port is whatever follows the LAST colon.
/// </para>
/// </summary>
internal static class RedisClusterNodeTable
{
    internal readonly record struct Node(string Address, string? HostName, int Port, bool IsReplica, bool HasSlots)
    {
        /// <summary>
        /// A primary with a slot field of any kind, a migration marker included. That covers an
        /// importing primary only on its OWN line: Redis prints the <c>[slot-&lt;-id]</c> /
        /// <c>[slot-&gt;-id]</c> markers solely on the answering node's <c>myself</c> line, and the
        /// table is only ever read from nodes that answered — so a primary that is importing its
        /// first slot and could not be asked shows no slot fields in any table this code reads,
        /// and is classified as owning none.
        /// </summary>
        public bool IsSlotOwner => !IsReplica && HasSlots;
    }

    private const int FirstSlotField = 8;

    /// <summary>The slots of every Redis Cluster.</summary>
    private const int SlotCount = 16384;

    /// <summary>What <see cref="TryReadAsync"/> runs on the node when the client will not send the command itself.</summary>
    internal const string NodesScript = "return redis.call('CLUSTER', 'NODES')";

    /// <summary>
    /// Parses a <c>CLUSTER NODES</c> reply as <paramref name="origin"/> — the endpoint the reply
    /// was read from, when known — reported it.
    /// </summary>
    internal static List<Node> Parse(string nodeTable, EndPoint? origin = null)
    {
        var nodes = new List<Node>();
        foreach (var line in nodeTable.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var fields = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (fields.Length < 3)
                continue;

            var address = fields[1];
            string? hostName = null;
            if (address.IndexOf(',') is var comma and >= 0)
            {
                hostName = address[(comma + 1)..];
                address = address[..comma];

                // Further fields may follow the name (shard-id=…), the way the node writes its own file.
                if (hostName.IndexOf(',') is var next and >= 0)
                    hostName = hostName[..next];
            }

            if (address.IndexOf('@') is var bus and >= 0)
                address = address[..bus];

            var flags = fields[2].Split(',');
            var hasSlots = fields.Length > FirstSlotField;
            var portSeparator = address.LastIndexOf(':');
            string host;
            if (portSeparator > 0
                && int.TryParse(address.AsSpan(portSeparator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var port))
            {
                host = address[..portSeparator];
            }
            else if (Array.Exists(flags, static flag => flag == "myself") && HostAndPort(origin) is ({ } originHost, var originPort))
            {
                // A node that was never MEET-ed and has no cluster-announce-ip prints its OWN line with
                // an empty IP (":6379@16379"). That line is the node the reply came from, so it is
                // reachable at the endpoint that was asked (StackExchange.Redis maps it the same way).
                // Kept as "no address", the only slot owner of a one-node cluster would match no
                // endpoint, and the coverage check would fail every scan.
                (host, port) = (originHost, originPort);
            }
            else
            {
                // No usable address (the noaddr flag prints ":0@0"). A line that lists slots is
                // kept anyway, under an address no endpoint can match: dropped, a slot owner
                // nobody can reach would vanish from the table, and a coverage check over the
                // rest would pass without its shard.
                if (!hasSlots)
                    continue;

                (host, port) = (string.Empty, 0);
            }

            nodes.Add(new Node(
                host,
                string.IsNullOrEmpty(hostName) ? null : hostName,
                port,
                IsReplica: Array.Exists(flags, static flag => flag is "slave" or "replica"),
                HasSlots: hasSlots));
        }

        return nodes;
    }

    /// <summary>
    /// Reads and parses <paramref name="clusterNode"/>'s view of the node table, or <c>null</c> when it
    /// cannot be read or lists nothing — which every caller treats as "unknown", never as "no slot
    /// owners". Whatever the read runs into ends that way: an exception that got out of here would fail
    /// the scan of a healthy cluster, and the publish of a response that has lost its waiter.
    /// </summary>
    internal static async Task<List<Node>?> TryReadAsync(IServer clusterNode, ILogger logger)
    {
        string? nodeTable;
        try
        {
            nodeTable = await ReadRawAsync(clusterNode).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try(
                (logger, ex, clusterNode),
                static s => s.logger.LogDebug(s.ex, "Could not read CLUSTER NODES from {EndPoint}.", s.clusterNode.EndPoint));

            // Refused for good, not out of reach: what the client itself goes by is the next best thing.
            return ex is RedisCommandException or RedisServerException && !RedisReplies.IsTransient(ex)
                ? FromClient(clusterNode)
                : null;
        }

        if (string.IsNullOrWhiteSpace(nodeTable))
            return null;

        var nodes = Parse(nodeTable, clusterNode.EndPoint);
        return nodes.Count == 0 ? null : nodes;
    }

    private static async Task<string?> ReadRawAsync(IServer clusterNode)
    {
        try
        {
            return await clusterNode.ClusterNodesRawAsync().ConfigureAwait(false);
        }
        catch (RedisCommandException)
        {
            // The client's refusal, before anything is sent: StackExchange.Redis takes CLUSTER for an
            // administrative command and wants allowAdmin=true in the connection string, which an
            // ordinary one does not have. Redis itself serves CLUSTER NODES to everybody, a script
            // included, and the client does not look into scripts.
            return (string?)await clusterNode.ExecuteAsync("EVAL", NodesScript, 0).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The table as the client keeps it for its own routing. It re-reads it at every connect, after a
    /// redirect and every half hour, so it can be behind, no more than the client's own idea of who is a
    /// primary. It also leaves out nodes that are marked as failed, and a failed slot owner is the very node
    /// that must not go missing: the table counts only when the nodes in it own every slot.
    /// </summary>
    private static List<Node>? FromClient(IServer clusterNode)
    {
        if (clusterNode.ClusterConfiguration is not { } topology)
            return null;

        var owned = 0;
        var table = new StringBuilder();
        foreach (var node in topology.Nodes)
        {
            table.Append(node.Raw).Append('\n');
            if (node.IsReplica)
                continue;

            foreach (var range in node.Slots)
                owned += range.To - range.From + 1;
        }

        return owned < SlotCount ? null : Parse(table.ToString(), clusterNode.EndPoint);
    }

    /// <summary>
    /// The node table as the first cluster node among <paramref name="candidates"/> that answers
    /// reports it, or <c>null</c> when none does — "unknown", like <see cref="TryReadAsync"/>.
    /// </summary>
    internal static async Task<List<Node>?> TryReadFromAnyAsync(IEnumerable<IServer> candidates, ILogger logger)
    {
        foreach (var candidate in candidates)
        {
            if (candidate.ServerType == ServerType.Cluster
                && await TryReadAsync(candidate, logger).ConfigureAwait(false) is { } nodes)
                return nodes;
        }

        return null;
    }

    /// <summary>
    /// The rule the recovery scan and the liveness probe share for cluster nodes that could not be
    /// asked, once the node table has been read: the slot owners it lists that none of
    /// <paramref name="covering"/> is (by <see cref="IsSameNode"/>). When that comes back empty,
    /// every slot owner was asked, so an endpoint in <paramref name="unanswered"/> is a node the
    /// table lists without slots, an alias of a covered owner, or one it does not list at all —
    /// a seed entry the cluster forgot, a DNS name it does not announce — and none of those can
    /// hold anything the covering nodes missed: each is logged at Debug and excused. Excusing an
    /// unlisted endpoint rests on the table being current; a table read before a newly added
    /// owner was announced would cover without it, which is why a table that cannot be read at
    /// all never gets here — callers keep that "unknown". One residual of the same kind: an
    /// unanswered primary that is importing its first slot looks slot-less to every other node
    /// (see <see cref="Node.IsSlotOwner"/>), so it is excused too, and keys already migrated to it
    /// go unread until it answers again.
    /// </summary>
    internal static List<string> UncoveredSlotOwners(
        List<Node> nodes,
        IReadOnlyCollection<EndPoint?> covering,
        IReadOnlyCollection<EndPoint?> unanswered,
        ILogger logger,
        string purpose)
    {
        var uncovered = new List<string>();
        foreach (var node in nodes)
        {
            if (node.IsSlotOwner && !covering.Any(endPoint => IsSameNode(node, endPoint)))
                uncovered.Add($"{node.Address}:{node.Port}");
        }

        if (uncovered.Count == 0 && logger.IsEnabled(LogLevel.Debug))
        {
            foreach (var endPoint in unanswered)
            {
                SafeLog.Try(
                    (logger, purpose, endPoint, OwnsNoSlots: OwnsNoSlots(nodes, endPoint)),
                    static s => s.logger.LogDebug(
                        "{Purpose}: Redis endpoint {EndPoint} could not be asked, but every slot owner in the cluster's node table was; it is {Standing} and cannot hold anything the asked nodes missed.",
                        s.purpose,
                        s.endPoint?.ToString() ?? "(unknown endpoint)",
                        s.OwnsNoSlots ? "listed without slots" : "not listed, or an alias of a covered owner"));
            }
        }

        return uncovered;
    }

    /// <summary>
    /// <c>true</c> only when the table LISTS <paramref name="endPoint"/> and lists it as a replica
    /// or as a node without slots. An endpoint the table does not list (a DNS name the cluster
    /// does not announce, a stale configuration entry) is unknown, and unknown is not "owns
    /// nothing" — on its own. Once every listed slot owner is covered, the shared rule above
    /// excuses it anyway (<see cref="UncoveredSlotOwners"/>).
    /// </summary>
    internal static bool OwnsNoSlots(List<Node> nodes, EndPoint? endPoint)
    {
        foreach (var node in nodes)
        {
            if (IsSameNode(node, endPoint))
                return !node.IsSlotOwner;
        }

        return false;
    }

    /// <summary>Whether <paramref name="endPoint"/> is the address (or announced hostname) and port the table lists <paramref name="node"/> at.</summary>
    internal static bool IsSameNode(Node node, EndPoint? endPoint)
    {
        var (host, port) = HostAndPort(endPoint);

        return host is not null
            && node.Port == port
            && (SameHost(node.Address, host) || (node.HostName is { } announced && SameHost(announced, host)));
    }

    private static (string? Host, int Port) HostAndPort(EndPoint? endPoint)
        => endPoint switch
        {
            IPEndPoint ip => (ip.Address.ToString(), ip.Port),
            DnsEndPoint dns => (dns.Host, dns.Port),
            _ => (null, 0)
        };

    private static bool SameHost(string left, string right)
        => IPAddress.TryParse(left, out var leftAddress) && IPAddress.TryParse(right, out var rightAddress)
            ? leftAddress.Equals(rightAddress)
            : string.Equals(left, right, StringComparison.OrdinalIgnoreCase);
}
