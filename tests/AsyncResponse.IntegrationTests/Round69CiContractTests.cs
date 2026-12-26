using System.Reflection;
using System.Text.RegularExpressions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Three things CI finds by name, where nothing else notices when the name changes: the sample app a
/// batch failed on, the test classes that run again on Valkey, and those that run against the native
/// sample. No Docker.
/// </summary>
[Trait(Batches.Trait, Batches.None)]
public sealed class Round69CiContractTests
{
    /// <summary>
    /// CI retries a batch whose fixture failed, unless the failure is a sample app's: that is the product.
    /// The fixture writes the text and a shell script reads it. Reworded on one side only, a start-up
    /// defect would be retried until it is green.
    /// </summary>
    [Fact]
    public void AnAppThatDoesNotStart_IsNamedTheWayTheRetryClassifierExpects()
    {
        var script = File.ReadAllText(Path.Combine(FindRepoRoot(), "scripts", "ci-retryable-failure.sh"));
        var signature = Regex.Match(script, "^SUT_APP_SIGNATURE=\"(?<pattern>[^\"]+)\"", RegexOptions.Multiline).Groups["pattern"].Value;
        Assert.NotEmpty(signature);

        var cause = new TimeoutException("The operation has timed out.");
        var failure = IntegrationFixture.AppFailure("itest-app-sqs", "did not start", cause);

        Assert.Equal("SUT app 'itest-app-sqs'", Regex.Match(failure.Message, signature).Value);
        Assert.Contains(cause.Message, failure.Message, StringComparison.Ordinal);
        Assert.Same(cause, failure.InnerException);
    }

    /// <summary>
    /// The redis-compat job runs the classes of the brokers batch that have "Redis" in their name against
    /// Valkey. A class that drives the batch's Redis under another name would silently not run there.
    /// </summary>
    [Fact]
    public void EveryBrokersClassThatDrivesRedis_IsRunAgainOnValkey()
    {
        var root = FindRepoRoot();
        Assert.Contains(
            "--filter-class \"*Redis*\"",
            File.ReadAllText(Path.Combine(root, ".github", "workflows", "ci.yml")),
            StringComparison.Ordinal);

        var missed = BatchAssignmentTests.TestClasses
            .Where(type => BatchAssignmentTests.BatchTrait(type) == Batches.Brokers && !type.FullName!.Contains("Redis", StringComparison.Ordinal))
            .Where(type => Regex.IsMatch(SourceOf(root, type), @"[Ff]ixture\.(RedisConnectionString|RedisTransport\w*Client)\b"))
            .Select(type => type.Name)
            .ToArray();

        Assert.True(missed.Length == 0, $"Put \"Redis\" into the name of: {string.Join(", ", missed)}");
    }

    /// <summary>
    /// The job integration-tests-aot runs the classes with the trait <c>sut=native</c>. One that drives a native app
    /// without it would silently not run there, and one that has it and drives none would prove nothing there.
    /// </summary>
    [Fact]
    public void EveryClassThatDrivesANativeApp_RunsInTheNativeJob()
    {
        var root = FindRepoRoot();
        Assert.Contains(
            $"--filter-trait \"{Batches.Sut}={Batches.NativeSut}\"",
            File.ReadAllText(Path.Combine(root, ".github", "workflows", "ci.yml")),
            StringComparison.Ordinal);

        // The AppHost says which apps run natively. Which client drives each of them is said here.
        var clients = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["itest-app-nats"] = nameof(IntegrationFixture.NatsClient),
            ["itest-app-nats-early-ack"] = nameof(IntegrationFixture.NatsEarlyAckClient),
            ["itest-app-postgresql"] = nameof(IntegrationFixture.PostgreSqlClient),
            ["itest-app-postgresql-early-ack"] = nameof(IntegrationFixture.PostgreSqlEarlyAckClient),
        };
        var nativeApps = Regex.Matches(
                File.ReadAllText(Path.Combine(root, "tests", "AsyncResponse.IntegrationTests.AppHost", "Program.cs")),
                @"AddSutApp\(\s*""(?<name>[^""]+)""(?<options>[^)]*)\)")
            .Where(app => !app.Groups["options"].Value.Contains("aotCapable: false", StringComparison.Ordinal))
            .Select(app => app.Groups["name"].Value);
        Assert.Equal(clients.Keys.Order(StringComparer.Ordinal), nativeApps.Order(StringComparer.Ordinal));

        var calls = clients.Values.Select(client => typeof(IntegrationFixture).GetProperty(client)!.GetMethod!.MetadataToken).ToHashSet();
        var drivers = BatchAssignmentTests.TestClasses.Where(type => CallsOneOf(type, calls)).Select(type => type.Name);
        var tagged = BatchAssignmentTests.TestClasses.Where(HasNativeTrait).Select(type => type.Name);

        var (missing, needless) = (drivers.Except(tagged).ToArray(), tagged.Except(drivers).ToArray());
        Assert.True(
            missing.Length + needless.Length == 0,
            $"[Trait(Batches.Sut, Batches.NativeSut)] belongs on the classes that drive a native app, and on no others. "
            + $"Missing on: {string.Join(", ", missing)}. Needless on: {string.Join(", ", needless)}");
    }

    private static bool HasNativeTrait(Type type) => type.GetCustomAttributesData().Any(attribute =>
        attribute.AttributeType == typeof(TraitAttribute)
        && attribute.ConstructorArguments is [{ Value: Batches.Sut }, { Value: Batches.NativeSut }]);

    /// <summary>
    /// Whether a class calls one of these methods of this assembly, in its own code or in what the compiler makes of its async
    /// methods and lambdas. The source would not do: not every class has a file of its own.
    /// </summary>
    private static bool CallsOneOf(Type type, HashSet<int> methods)
    {
        const BindingFlags Own = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        const byte Call = 0x28, CallVirtual = 0x6F; // The method's token follows.
        foreach (var method in type.GetMethods(Own).Concat<MethodBase>(type.GetConstructors(Own)))
        {
            var code = method.GetMethodBody()?.GetILAsByteArray() ?? [];
            for (var at = 0; at + sizeof(int) < code.Length; at++)
            {
                if (code[at] is Call or CallVirtual && methods.Contains(BitConverter.ToInt32(code, at + 1)))
                    return true;
            }
        }

        return type.GetNestedTypes(Own).Any(nested => CallsOneOf(nested, methods));
    }

    /// <summary>The file of a test class of the brokers batch: each has one of its own, named after it.</summary>
    private static string SourceOf(string root, Type type)
    {
        while (type.DeclaringType is { } outer)
            type = outer;

        return File.ReadAllText(Path.Combine(root, "tests", "AsyncResponse.IntegrationTests", $"{type.Name}.cs"));
    }

    private static string FindRepoRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "AsyncResponse.slnx")))
                return directory.FullName;
        }

        throw new InvalidOperationException("Repository root (AsyncResponse.slnx) not found above the test base directory.");
    }
}
