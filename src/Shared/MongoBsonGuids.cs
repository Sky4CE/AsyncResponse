using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;

namespace AsyncResponse.Internal;

/// <summary>
/// A stored <see cref="Guid"/> as standard BSON binary (subtype 4), set on the member itself
/// (<c>[BsonSerializer(typeof(StandardBsonGuidSerializer))]</c>) so the global serializer registry
/// is never consulted: the <see cref="Guid"/> counterpart of <see cref="UtcBsonDateSerializer"/>.
/// Shared source, compiled into the channel and transport packages: every <see cref="Guid"/> member
/// of their documents carries it (the durable-flow documents have none).
/// <para>
/// <c>[BsonGuidRepresentation]</c> would not do: like <c>[BsonDateTimeOptions]</c> it only
/// reconfigures the driver's own <see cref="GuidSerializer"/>. For a host that registered its own
/// <c>IBsonSerializer&lt;Guid&gt;</c> — typically one that reads both legacy (subtype 3) and standard
/// values while its data is being migrated — freezing the class map throws
/// <see cref="NotSupportedException"/>, and every store operation fails with it.
/// </para>
/// </summary>
internal sealed class StandardBsonGuidSerializer : SerializerBase<Guid>
{
    internal static readonly GuidSerializer Pinned = new(GuidRepresentation.Standard);

    public override Guid Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Pinned.Deserialize(context, args);

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, Guid value)
        => Pinned.Serialize(context, args, value);
}

/// <summary>The nullable twin of <see cref="StandardBsonGuidSerializer"/>, for optional ids (a claim's lock id).</summary>
internal sealed class NullableStandardBsonGuidSerializer : SerializerBase<Guid?>
{
    private static readonly NullableSerializer<Guid> Pinned = new(StandardBsonGuidSerializer.Pinned);

    public override Guid? Deserialize(BsonDeserializationContext context, BsonDeserializationArgs args)
        => Pinned.Deserialize(context, args);

    public override void Serialize(BsonSerializationContext context, BsonSerializationArgs args, Guid? value)
        => Pinned.Serialize(context, args, value);
}
