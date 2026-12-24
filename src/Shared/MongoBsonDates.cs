using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;

namespace AsyncResponse.Internal;

/// <summary>
/// A stored instant as a UTC BSON date, set on the member itself
/// (<c>[BsonSerializer(typeof(UtcBsonDateSerializer))]</c>) so the global serializer registry is
/// never consulted. Shared source, compiled into the channel, transport, and durable-flow
/// packages: every <see cref="DateTime"/> member of their documents carries it.
/// <para>
/// Every instant those stores persist is stamped by the server (<c>$$NOW</c> pipelines, or the
/// server's <c>hello.localTime</c>), so the stored value is always a BSON date. How a filter value
/// is written, and how a stored one is read, must not depend on what the host has registered. A
/// <c>DateTimeSerializer(BsonType.String)</c> (or Document/Int64) would turn every date filter
/// into a string, which never matches a BSON date: the channel's message sweep would find nothing,
/// and no response would be delivered live. A string-only <c>IBsonSerializer&lt;DateTime&gt;</c>
/// of the host's own would throw <see cref="FormatException"/> on every stored date: every channel
/// read would fail, and the transport's claim would bury every job as unreadable without running
/// it.
/// </para>
/// <para>
/// <c>[BsonDateTimeOptions]</c> would not do: it RECONFIGURES whatever serializer the registry
/// returns for <see cref="DateTime"/>, and for a host that registered its own
/// <c>IBsonSerializer&lt;DateTime&gt;</c> (anything but the driver's <see cref="DateTimeSerializer"/>)
/// freezing the class map throws <see cref="NotSupportedException"/>, failing every store
/// operation. The driver's serializers are sealed, so this delegates to a privately held one
/// instead of deriving from it.
/// </para>
/// <para>
/// The <see cref="Guid"/> ids of the channel's and the transport's documents are pinned the same
/// way, by <c>StandardBsonGuidSerializer</c>; the durable-flow documents have none.
/// </para>
/// </summary>
internal sealed class UtcBsonDateSerializer : SerializerBase<DateTime>
{
    internal static readonly DateTimeSerializer Pinned = new(DateTimeKind.Utc, BsonType.DateTime);

    public override DateTime Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Pinned.Deserialize(context, args);

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, DateTime value)
        => Pinned.Serialize(context, args, value);
}

/// <summary>The nullable twin of <see cref="UtcBsonDateSerializer"/>, for optional instants (a lease expiry, an ack time).</summary>
internal sealed class NullableUtcBsonDateSerializer : SerializerBase<DateTime?>
{
    private static readonly NullableSerializer<DateTime> Pinned = new(UtcBsonDateSerializer.Pinned);

    public override DateTime? Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Pinned.Deserialize(context, args);

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, DateTime? value)
        => Pinned.Serialize(context, args, value);
}
