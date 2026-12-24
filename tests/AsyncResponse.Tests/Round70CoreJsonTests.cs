using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using AsyncResponse.Channels.MongoDB;
using AsyncResponse.Channels.PostgreSQL;
using AsyncResponse.Channels.SqlServer;
using AsyncResponse.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Reading JSON that somebody else wrote, and writing what the application publishes. What a payload's own type says
/// about a value it refuses stays out of logs and traces, and text that is no valid Unicode counts as unreadable, like
/// any other broken JSON.
/// </summary>
public sealed class Round70CoreJsonTests
{
    private const string Secret = "DE89370400440532013000";
    private const string CorrelationId = "round70-json";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    // ----- types that refuse a value, each saying which one -----
    // Nothing that throws here may be inlined: a method that is has no frame to be named by.

    public sealed class Account
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public Account(string iban)
            => Iban = iban.StartsWith("GB", StringComparison.Ordinal) ? iban : throw new ArgumentException($"'{iban}' is not an account of this bank.", nameof(iban));

        public string Iban { get; }
    }

    public sealed class GuardedByAConstructor : IAsyncResponsePayload
    {
        public Account? Account { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class GuardedByASetter : IAsyncResponsePayload
    {
        public string? Account
        {
            get => null;
            [MethodImpl(MethodImplOptions.NoInlining)]
            set => throw new InvalidOperationException("no such account", new KeyNotFoundException(value));
        }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class GuardedByAConverter : IAsyncResponsePayload
    {
        [JsonConverter(typeof(NumberConverter))]
        public long Account { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>The runtime's own message quotes what it could not parse.</summary>
    public sealed class NumberConverter : JsonConverter<long>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override long Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => long.Parse(reader.GetString()!, CultureInfo.InvariantCulture);

        public override void Write(Utf8JsonWriter writer, long value, JsonSerializerOptions options)
            => writer.WriteStringValue(value.ToString(CultureInfo.InvariantCulture));
    }

    /// <summary>Refuses through one of the runtime's guards, in a generic type.</summary>
    public sealed class GuardedByAGuard : IAsyncResponsePayload
    {
        [JsonConverter(typeof(SafeConverter<string>))]
        public string? Account { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class SafeConverter<T> : JsonConverter<T>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override T Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            ArgumentOutOfRangeException.ThrowIfNotEqual(reader.GetString(), "GB");
            return default!;
        }

        public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    /// <summary>Refuses with the very exception type the library itself uses.</summary>
    public sealed class GuardedWithInvalidData : IAsyncResponsePayload
    {
        public string? Account
        {
            get => null;
            [MethodImpl(MethodImplOptions.NoInlining)]
            set => throw new InvalidDataException($"unknown account {value}");
        }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Looks something up by a name it has read. The runtime quotes that name when there is no such thing.</summary>
    public sealed class LooksUpAType : IAsyncResponsePayload
    {
        [JsonConverter(typeof(TypeNameConverter))]
        public object? Account { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class TypeNameConverter : JsonConverter<object>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override object? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => Type.GetType(reader.GetString()!, throwOnError: true);

        public override void Write(Utf8JsonWriter writer, object value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    public sealed class LooksUpAFile : IAsyncResponsePayload
    {
        [JsonConverter(typeof(FileConverter))]
        public string? Account { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class FileConverter : JsonConverter<string>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override string Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => File.ReadAllText(reader.GetString()!);

        public override void Write(Utf8JsonWriter writer, string value, JsonSerializerOptions options) => writer.WriteStringValue(value);
    }

    private const string NestedAccount = $$$"""{"Account":{"Iban":"{{{Secret}}}"}}""";
    private const string PlainAccount = $$"""{"Account":"{{Secret}}"}""";

    /// <summary>The type, a body it refuses, what it throws, and the method that does: its own, not the runtime's below it.</summary>
    public static TheoryData<Type, string, Type, string> Refusals => new()
    {
        { typeof(GuardedByAConstructor), NestedAccount, typeof(ArgumentException), $"{nameof(Account)}..ctor" },
        { typeof(GuardedByASetter), PlainAccount, typeof(InvalidOperationException), $"{nameof(GuardedByASetter)}.set_Account" },
        { typeof(GuardedByAConverter), PlainAccount, typeof(FormatException), $"{nameof(NumberConverter)}.Read" },
        { typeof(GuardedWithInvalidData), PlainAccount, typeof(InvalidDataException), $"{nameof(GuardedWithInvalidData)}.set_Account" },
        { typeof(GuardedByAGuard), PlainAccount, typeof(ArgumentOutOfRangeException), $"+SafeConverter`1.{nameof(SafeConverter<string>.Read)}." },
        { typeof(LooksUpAType), PlainAccount, typeof(TypeLoadException), $"{nameof(TypeNameConverter)}.Read" },
        { typeof(LooksUpAFile), PlainAccount, typeof(FileNotFoundException), $"{nameof(FileConverter)}.Read" }
    };

    /// <summary>Every way in: the four readers, and the envelope the broker channels read a payload in.</summary>
    private const int Readers = 5;

    private static object? Read<T>(string json, int reader)
    {
        switch (reader)
        {
            case 0:
                return JsonSafety.SafeDeserialize<T>(json);
            case 1:
                return JsonSafety.SafeDeserialize(json, typeof(T));
            case 2:
                return JsonSafety.SafeDeserialize(Encoding.UTF8.GetBytes(json), AsyncResponseJson.GetTypeInfo<T>(AsyncResponseJson.Default));
            case 3:
                using (var document = JsonDocument.Parse(json))
                    return JsonSafety.SafeDeserialize(document.RootElement, typeof(T));
            default:
                return AsyncResponseEnvelopeJson.SafeDeserialize<T>("{\"SchemaVersion\":1,\"Success\":true,\"Payload\":" + json + "}");
        }
    }

    private static object? Read(Type type, string json, int reader)
        => typeof(Round70CoreJsonTests)
            .GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
            .Single(method => method is { Name: nameof(Read), IsGenericMethodDefinition: true })
            .MakeGenericMethod(type)
            .Invoke(null, BindingFlags.DoNotWrapExceptions, binder: null, [json, reader], culture: null);

    [Theory]
    [MemberData(nameof(Refusals))]
    public void AValueThatItsTypeRefuses_IsReportedByTypesPlaceAndSizeOnly(Type type, string json, Type thrown, string place)
    {
        for (var reader = 0; reader < Readers; reader++)
        {
            var failure = Assert.Throws<InvalidDataException>(() => Read(type, json, reader));

            Assert.DoesNotContain(Secret, failure.ToString(), StringComparison.Ordinal);
            Assert.Null(failure.InnerException);
            Assert.Contains(type.Name, failure.Message, StringComparison.Ordinal);
            Assert.Contains(thrown.FullName!, failure.Message, StringComparison.Ordinal);
            Assert.Contains(place, failure.Message, StringComparison.Ordinal);
            if (reader < 4)
                Assert.Contains($"({json.Length} UTF-", failure.Message, StringComparison.Ordinal);
        }
    }

    // ----- what is wrong with a type itself can be said: it is found out before the payload is looked at -----

    public sealed class Unbindable(string nothingHasThisName) : IAsyncResponsePayload
    {
        public string? Message { get; } = nothingHasThisName;

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class HoldsUnbindable : IAsyncResponsePayload
    {
        public Unbindable? Inner { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    [Theory]
    [InlineData(typeof(Unbindable), """{"Message":"a"}""")]
    [InlineData(typeof(HoldsUnbindable), """{"Inner":{"Message":"a"}}""")]
    public void AContractThatCannotBeBuilt_StillSaysWhy(Type type, string json)
    {
        for (var reader = 0; reader < Readers; reader++)
        {
            var failure = Assert.Throws<InvalidOperationException>(() => Read(type, json, reader));

            Assert.Contains("constructor", failure.Message, StringComparison.Ordinal);
            Assert.Contains(nameof(Unbindable), failure.Message, StringComparison.Ordinal);
        }
    }

    // ----- nor does what the deployment lacks come from the payload: a type, a member, an assembly -----

    private const string MissingAssembly = "Could not load file or assembly 'Currency, Version=2.0.0.0, Culture=neutral, PublicKeyToken=null'.";

    [JsonConverter(typeof(IncompleteConverter))]
    public sealed class Incomplete : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>Throws what the runtime throws where it cannot prepare a method. The body says which.</summary>
    public sealed class IncompleteConverter : JsonConverter<Incomplete>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override Incomplete Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => throw (reader.GetInt32() switch
            {
                0 => new MissingMethodException("Method not found: 'Void Currency.Money..ctor(System.Decimal)'."),
                1 => new TypeLoadException("Could not load type 'Currency.Money' from assembly 'Currency, Version=2.0.0.0'."),
                2 => new DllNotFoundException("Unable to load shared library 'Currency' or one of its dependencies."),
                _ => new BadImageFormatException(MissingAssembly)
            });

        public override void Write(Utf8JsonWriter writer, Incomplete value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    [Theory]
    [InlineData("0", typeof(MissingMethodException))]
    [InlineData("1", typeof(TypeLoadException))]
    [InlineData("2", typeof(DllNotFoundException))]
    [InlineData("3", typeof(BadImageFormatException))]
    public void WhatTheDeploymentLacks_IsSaidInFull(string json, Type expected)
    {
        for (var reader = 0; reader < Readers; reader++)
            Assert.Contains("Currency", Assert.Throws(expected, () => Read(typeof(Incomplete), json, reader)).Message, StringComparison.Ordinal);
    }

    /// <summary>The runtime's own exception: it is raised for the method that uses what is missing, not by one of the runtime's.</summary>
    [Fact]
    public void ATypeThatTheConstructorCannotFind_IsNamedByTheRuntime()
    {
        var module = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("Round70.Shop"), AssemblyBuilderAccess.Run).DefineDynamicModule("Round70.Shop");
        var neverCreated = module.DefineType("Round70.Shop.Money", TypeAttributes.Public).DefineDefaultConstructor(MethodAttributes.Public);
        var order = module.DefineType("Round70.Shop.Order", TypeAttributes.Public);
        var constructor = order.DefineConstructor(MethodAttributes.Public, CallingConventions.Standard, Type.EmptyTypes).GetILGenerator();
        constructor.Emit(OpCodes.Ldarg_0);
        constructor.Emit(OpCodes.Call, typeof(object).GetConstructor(Type.EmptyTypes)!);
        constructor.Emit(OpCodes.Newobj, neverCreated);
        constructor.Emit(OpCodes.Pop);
        constructor.Emit(OpCodes.Ret);
        var type = order.CreateType();

        for (var reader = 0; reader < Readers; reader++)
            Assert.Contains("Round70.Shop.Money", Assert.Throws<TypeLoadException>(() => Read(type, "{}", reader)).Message, StringComparison.Ordinal);
    }

    [JsonConverter(typeof(MissingAssemblyFactory))]
    public sealed class Price;

    /// <summary>Building the contract runs into a missing assembly, as reflection does over a property of a type from there.</summary>
    public sealed class MissingAssemblyFactory : JsonConverterFactory
    {
        public override bool CanConvert(Type typeToConvert) => true;

        public override JsonConverter CreateConverter(Type typeToConvert, JsonSerializerOptions options) => throw new FileNotFoundException(MissingAssembly);
    }

    public sealed class Line
    {
        public Price? Price { get; set; }
    }

    public sealed class Basket : IAsyncResponsePayload
    {
        public Line? Line { get; set; }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    [Theory]
    [InlineData(typeof(Line), """{"Price":{}}""")]
    [InlineData(typeof(Basket), """{"Line":{"Price":{}}}""")]
    public void AnAssemblyThatAContractCannotFind_IsNamed(Type type, string json)
    {
        for (var reader = 0; reader < Readers; reader++)
            Assert.Contains("Currency", Assert.Throws<FileNotFoundException>(() => Read(type, json, reader)).Message, StringComparison.Ordinal);
    }

    /// <summary>What a static constructor runs into stands behind the exception that is thrown.</summary>
    private static class Rates
    {
        public static readonly string All;

        static Rates() => All = File.ReadAllText("round70-rates-that-nobody-has-deployed.json");
    }

    [JsonConverter(typeof(RatesConverter))]
    public sealed class NeedsRates : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class RatesConverter : JsonConverter<NeedsRates>
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        public override NeedsRates Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => throw new InvalidOperationException(Rates.All);

        public override void Write(Utf8JsonWriter writer, NeedsRates value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    [Fact]
    public void TheCauseBehindAnException_IsNamedWithItsPlaceToo()
    {
        for (var reader = 0; reader < Readers; reader++)
        {
            var failure = Assert.Throws<InvalidDataException>(() => Read(typeof(NeedsRates), "{}", reader));

            Assert.Contains($"{typeof(TypeInitializationException)} in {typeof(RatesConverter)}.Read", failure.Message, StringComparison.Ordinal);
            Assert.Contains($"{typeof(FileNotFoundException)} in {typeof(Rates)}..cctor", failure.Message, StringComparison.Ordinal);
        }
    }

    // ----- a shortage of memory says nothing about the payload, which may well be readable -----

    [JsonConverter(typeof(OutOfMemoryConverter))]
    public sealed class TooMuch : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class OutOfMemoryConverter : JsonConverter<TooMuch>
    {
        public override TooMuch Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => throw new OutOfMemoryException();

        public override void Write(Utf8JsonWriter writer, TooMuch value, JsonSerializerOptions options) => writer.WriteNullValue();
    }

    [Fact]
    public void AShortageOfMemory_IsNotTakenForABrokenPayload()
    {
        for (var reader = 0; reader < Readers; reader++)
            Assert.Throws<OutOfMemoryException>(() => Read<TooMuch>("{}", reader));
    }

    // ----- the same from outside: logs, callbacks, waiters -----

    public interface IBank
    {
        Task FailAsync(Exception exception);

        Task PayAsync(Account account);

        Task NoteAsync(string text);

        Task KeepAsync(Unwritable payload);

        Task StockAsync(Line line);
    }

    private sealed class Bank : IBank
    {
        public ConcurrentQueue<Exception> Failures { get; } = new();

        public ConcurrentQueue<string> Done { get; } = new();

        public Task FailAsync(Exception exception)
        {
            Failures.Enqueue(exception);
            return Task.CompletedTask;
        }

        public Task PayAsync(Account account)
        {
            Done.Enqueue(account.Iban);
            return Task.CompletedTask;
        }

        public Task NoteAsync(string text)
        {
            Done.Enqueue(text);
            return Task.CompletedTask;
        }

        public Task KeepAsync(Unwritable payload) => Task.CompletedTask;

        public Task StockAsync(Line line) => Task.CompletedTask;
    }

    private sealed class EveryCategory(CollectingLogger log) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => log;

        public void Dispose()
        {
        }
    }

    private static ServiceProvider Build(Bank bank, CollectingLogger log, TimeProvider? clock = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.ClearProviders().SetMinimumLevel(LogLevel.Trace).AddProvider(new EveryCategory(log)));
        services.AddSingleton<IBank>(bank);
        if (clock is not null)
            services.AddSingleton(clock);
        services.AddAsyncResponse().WithInMemoryChannel().WithInMemoryTransport();
        return services.BuildServiceProvider();
    }

    private static Task RegisterAsync(IServiceProvider provider, Type payloadType)
        => provider.GetRequiredService<IRecoveryStateStore>().SaveAsync(
            CorrelationId,
            new RecoveryState
            {
                RegistrationId = Guid.NewGuid(),
                CorrelationId = CorrelationId,
                PayloadTypeFullName = payloadType.FullName,
                RegisteredAtUtc = DateTime.UtcNow,
                FailureCallback = new ReflectionCallDto
                {
                    ServiceInterfaceFullName = typeof(IBank).FullName!,
                    MethodName = nameof(IBank.FailAsync),
                    Params = [CallbackParam.ForPlaceholder(PlaceholderType.Exception)]
                }
            },
            TimeSpan.FromHours(1));

    private static string Job(string method, string argumentJson)
        => $$$"""{"SchemaVersion":1,"Call":{"ServiceInterfaceFullName":"{{{typeof(IBank).FullName}}}","MethodName":"{{{method}}}","Params":[{"Value":{{{argumentJson}}}}]}}""";

    private static void AssertNothingLogged(string text, CollectingLogger log)
        => Assert.DoesNotContain(log.Entries, entry => $"{entry.Message} {entry.Exception}".Contains(text, StringComparison.Ordinal));

    [Theory]
    [MemberData(nameof(Refusals))]
    public async Task ALostResponseThatItsTypeRefuses_ReachesTheLogAndTheCallbackWithoutTheValue(Type type, string json, Type thrown, string place)
    {
        var bank = new Bank();
        var log = new CollectingLogger();
        await using var provider = Build(bank, log);
        await RegisterAsync(provider, type);

        await provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(json, CorrelationId);

        var failure = Assert.IsType<AsyncResponseDomainFailureException>(Assert.Single(bank.Failures));
        Assert.Contains(thrown.FullName!, failure.InnerException?.Message, StringComparison.Ordinal);
        Assert.Contains(place, failure.InnerException?.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, failure.ToString(), StringComparison.Ordinal);
        AssertNothingLogged(Secret, log);

        // Whoever needs the payload finds it where it always is.
        Assert.Equal(json, failure.PayloadJson);
    }

    [Fact]
    public async Task AJobArgumentThatItsTypeRefuses_ReachesTheLogAndTheTransportWithoutTheValue()
    {
        var bank = new Bank();
        var log = new CollectingLogger();
        await using var provider = Build(bank, log);

        var refused = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => provider.GetRequiredService<IAsyncResponseIngress>()
            .HandleWorkerMessageAsync(Job(nameof(IBank.PayAsync), $$"""{"Iban":"{{Secret}}"}""")));

        Assert.Contains(typeof(ArgumentException).FullName!, refused.InnerException?.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, refused.ToString(), StringComparison.Ordinal);
        Assert.Contains(log.Entries, entry => ReferenceEquals(entry.Exception, refused));
        AssertNothingLogged(Secret, log);
        Assert.Empty(bank.Done);
    }

    public sealed class LooseAccount : IAsyncResponsePayload
    {
        public Dictionary<string, string> Account { get; set; } = [];

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWaiterWhosePayloadTypeRefusesTheValue_FaultsWithoutIt(bool typed)
    {
        var log = new CollectingLogger();
        await using var provider = Build(new Bank(), log);
        await using var waiter = await provider.GetRequiredService<IAsyncResponseSubscriber>()
            .CreateResponseWaiter<GuardedByAConstructor>(CorrelationId, timeout: TimeSpan.FromMinutes(5));

        await (typed
            ? provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(new LooseAccount { Account = { ["Iban"] = Secret } }, CorrelationId)
            : provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(NestedAccount, CorrelationId));

        var fault = await Assert.ThrowsAsync<InvalidDataException>(() => waiter.ResponseTask.WaitAsync(HangGuard));
        Assert.Contains(typeof(ArgumentException).FullName!, fault.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, fault.ToString(), StringComparison.Ordinal);
        AssertNothingLogged(Secret, log);
    }

    // ----- the other direction: a payload that cannot be written -----

    public sealed class Unwritable : IAsyncResponsePayload
    {
        public string Account
        {
            [MethodImpl(MethodImplOptions.NoInlining)]
            get => throw new ArgumentException($"'{Secret}' has been closed.");
        }

        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    /// <summary>
    /// The exception is the application's, and the application gets it as it is. The library names its type and place in the
    /// trace, and says no more: whoever reads traces need not be allowed to read payloads.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WhatAPayloadThrowsWhileItIsWritten_ReachesTheCallerInFull_AndTheTraceWithoutTheValue(bool asJobArgument)
    {
        var log = new CollectingLogger();
        await using var provider = Build(new Bank(), log);
        using var spans = new Round70Spans();
        var payload = new Unwritable();

        var refusal = await Assert.ThrowsAsync<ArgumentException>(() => asJobArgument
            ? provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IBank>(bank => bank.KeepAsync(payload))
            : provider.GetRequiredService<IAsyncResponsePublisher>().SetResponse(payload, CorrelationId));

        Assert.Contains(Secret, refusal.Message, StringComparison.Ordinal);
        AssertNothingLogged(Secret, log);
        var failed = Assert.Single(spans.Ended, span => span.Status is ActivityStatusCode.Error);
        Assert.Equal(typeof(ArgumentException).FullName, failed.GetTagItem("error.type"));
        Assert.DoesNotContain(Secret, failed.StatusDescription, StringComparison.Ordinal);
        Assert.Contains($"{nameof(Unwritable)}.get_Account", failed.StatusDescription, StringComparison.Ordinal);
    }

    /// <summary>A job's argument is written by its own type, and what that type lacks can be said here as well.</summary>
    [Fact]
    public async Task AnAssemblyThatAnArgumentCannotFind_IsNamedInTheTrace()
    {
        await using var provider = Build(new Bank(), new CollectingLogger());
        using var spans = new Round70Spans();
        var line = new Line { Price = new Price() };

        await Assert.ThrowsAsync<FileNotFoundException>(
            () => provider.GetRequiredService<IAsyncResponseBuilder>().EnqueueWorkerAsync<IBank>(bank => bank.StockAsync(line)));

        Assert.Equal(MissingAssembly, Assert.Single(spans.Ended, span => span.Status is ActivityStatusCode.Error).StatusDescription);
    }

    /// <summary>
    /// What the channels ask before they log a failed publish. Only what ended the writing of a payload is replaced: any
    /// other exception is the best an operator can get.
    /// </summary>
    [Fact]
    public void OnlyWhatEndedTheWritingOfAPayload_IsReplacedInALog()
    {
        var refusal = Assert.Throws<ArgumentException>(() => AsyncResponseEnvelopeJson.Serialize(new AsyncResponseEnvelope<Unwritable> { Success = true, Payload = new Unwritable() }));
        var logged = Assert.IsType<InvalidDataException>(JsonSafety.ForLog(refusal));
        Assert.DoesNotContain(Secret, logged.ToString(), StringComparison.Ordinal);
        Assert.Contains($"{typeof(ArgumentException)} in {typeof(Unwritable)}.get_Account", logged.Message, StringComparison.Ordinal);

        var outage = new IOException("the server has closed the connection");
        Assert.Same(outage, JsonSafety.ForLog(outage));

        var missing = Assert.Throws<FileNotFoundException>(() => AsyncResponseJson.Serialize(new Line { Price = new Price() }));
        Assert.Same(missing, JsonSafety.ForLog(missing));

        // The library's own advice, which the serializer has wrapped in one that quotes the path it was at.
        var unregistered = Assert.ThrowsAny<NotSupportedException>(
            () => AsyncResponseEnvelopeJson.Serialize(new AsyncResponseEnvelope<Unregistered> { Success = true, Payload = new Unregistered() }));
        Assert.StartsWith("No JSON metadata is available", JsonSafety.ForLog(unregistered).Message, StringComparison.Ordinal);
        Assert.DoesNotContain("Path:", JsonSafety.ForLog(unregistered).Message, StringComparison.Ordinal);
    }

    /// <summary>Has a member whose type nobody registered, as in an application without reflection.</summary>
    [JsonConverter(typeof(UnregisteredConverter))]
    public sealed class Unregistered : IAsyncResponsePayload
    {
        public RecoveryAction OnRecovery() => RecoveryAction.Resume;
    }

    public sealed class UnregisteredConverter : JsonConverter<Unregistered>
    {
        public override Unregistered Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) => throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, Unregistered value, JsonSerializerOptions options)
            => AsyncResponseJson.GetTypeInfo(typeof(Line), new JsonSerializerOptions { TypeInfoResolver = JsonTypeInfoResolver.Combine() });
    }

    // ----- half a surrogate pair: text a SQL Server column can hold and no JSON reader accepts -----

    private const char HalfAPair = '\ud800';

    // Built here and picked by number: a test runner replaces such a character in the name or data of a test.
    private static string InvalidUnicode(int which) => which switch
    {
        0 => $"{{\"note\":\"a{HalfAPair}b\"}}",
        1 => $"garbage{HalfAPair}",
        2 => $"{{\"SchemaVersion\":99,\"note\":\"{HalfAPair}\"}}",
        _ => Job(nameof(IBank.NoteAsync), $"\"a{HalfAPair}b\"")
    };

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AWorkerMessageThatIsNoValidUnicode_IsRejectedForGood(int which)
    {
        var bank = new Bank();
        var log = new CollectingLogger();
        await using var provider = Build(bank, log);
        using var outcomes = new Round70WorkerOutcomes();

        // Returns, so the transport acknowledges it: no redelivery could make it readable.
        await provider.GetRequiredService<IAsyncResponseIngress>().HandleWorkerMessageAsync(InvalidUnicode(which));

        Assert.Equal(["rejected"], outcomes.Seen);
        Assert.Contains(log.Messages, message => message.Contains("cannot parse", StringComparison.Ordinal));
        Assert.Empty(bank.Done);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void TextThatIsNoValidUnicode_IsUnreadable(int reader)
    {
        for (var which = 0; which < 4; which++)
        {
            var failure = Assert.Throws<InvalidDataException>(() => Read<Dictionary<string, object>>(InvalidUnicode(which), reader));
            Assert.Contains("not valid Unicode", failure.Message, StringComparison.Ordinal);
            Assert.Contains($"({InvalidUnicode(which).Length} UTF-16 code units)", failure.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>The rest of the lookup or of the watchdog's scan goes on, as beside any other broken row.</summary>
    [Fact]
    public void ARecoveryRowThatIsNoValidUnicode_CountsAsUnreadable()
    {
        var log = new CollectingLogger();
        foreach (var store in new object[]
                 {
                     new PostgreSqlRecoveryStateStore(null!, log.For<PostgreSqlRecoveryStateStore>()),
                     new SqlServerRecoveryStateStore(null!, log.For<SqlServerRecoveryStateStore>()),
                     new MongoDbRecoveryStateStore(null!, log.For<MongoDbRecoveryStateStore>())
                 })
        {
            object?[] arguments = [InvalidUnicode(0), null, 0];
            var state = store.GetType()
                .GetMethod("DeserializeState", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(store, BindingFlags.DoNotWrapExceptions, binder: null, arguments, culture: null);

            Assert.Null(state);
            Assert.Equal(1, arguments[2]);
        }
    }

    [Fact]
    public void AFlowLedgerThatIsNoValidUnicode_IsUnreadable()
        => Assert.Throws<FlowStateUnreadableException>(() => FlowStateJson.Deserialize(InvalidUnicode(0), "flow-1"));

    /// <summary>It cannot become readable, so it does not go through the pauses for what is only out of reach.</summary>
    [Fact]
    public async Task AResponseThatIsNoValidUnicode_FailsItsFlowAtOnce()
    {
        var clock = new VirtualTimeProvider();
        var start = clock.GetUtcNow();
        var bank = new Bank();
        await using var provider = Build(bank, new CollectingLogger(), clock);
        await RegisterAsync(provider, typeof(GuardedByAConstructor));

        var delivery = provider.GetRequiredService<IAsyncResponseIngress>().HandleResponseMessageAsync(InvalidUnicode(0), CorrelationId);
        var giveUp = DateTime.UtcNow + HangGuard;
        while (!delivery.IsCompleted && DateTime.UtcNow < giveUp)
        {
            if (clock.NextTimerDueAt is { } due)
                clock.AdvanceTo(due);
            await Task.Delay(1);
        }

        await delivery.WaitAsync(HangGuard);
        Assert.IsType<InvalidDataException>(Assert.Single(bank.Failures));
        Assert.Equal(start, clock.GetUtcNow());
    }
}
