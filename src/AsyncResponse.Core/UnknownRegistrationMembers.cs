using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace AsyncResponse;

/// <summary>
/// Lets a recovery store write back what it does not know. The Redis and NATS channels keep all
/// registrations of a correlation id in one value, so a host that adds or removes its own writes the
/// others back as well. In a rolling upgrade some of them come from a newer version, and whatever that
/// version has added to a registration would be lost on the way.
/// <para>
/// A store adds <see cref="Keep"/> to the resolver it reads and writes that value with. The members then
/// stay with the object they were read into, and are written again after the ones this version knows. A
/// registration without such members is written byte for byte as it would be without the modifier.
/// </para>
/// <para>
/// Not a <c>[JsonExtensionData]</c> member on the types themselves: it would have to be internal, and an
/// internal member marked <c>[JsonInclude]</c> breaks every <c>JsonSerializerContext</c> outside the library
/// that covers the type (a warning when it is compiled, an exception when it is used). An application with
/// a recovery store of its own needs such a context under Native AOT.
/// </para>
/// </summary>
internal static class UnknownRegistrationMembers
{
    private static readonly ConditionalWeakTable<object, Dictionary<string, JsonElement>> _members = new();

    /// <summary>
    /// The contract modifier: <c>resolver.WithAddedModifier(UnknownRegistrationMembers.Keep)</c>. The
    /// resolver needs metadata for <c>Dictionary&lt;string, JsonElement&gt;</c>.
    /// </summary>
    public static void Keep(JsonTypeInfo typeInfo)
    {
        if (typeInfo.Type != typeof(RecoveryState) && typeInfo.Type != typeof(ReflectionCallDto) && typeInfo.Type != typeof(CallbackParam))
            return;

        typeInfo.Properties.Add(JsonMetadataServices.CreatePropertyInfo(
            typeInfo.Options,
            new JsonPropertyInfoValues<Dictionary<string, JsonElement>?>
            {
                IsProperty = true,
                IsPublic = true,
                IsExtensionData = true,
                DeclaringType = typeInfo.Type,
                PropertyName = "UnknownMembers",
                Getter = static owner => _members.TryGetValue(owner, out var members) ? members : null,
                Setter = static (owner, members) =>
                {
                    if (members is not null)
                        _members.AddOrUpdate(owner, members);
                }
            }));
    }
}
