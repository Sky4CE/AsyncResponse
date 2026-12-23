using System.Text.RegularExpressions;
using Xunit;

namespace AsyncResponse.IntegrationTests;

/// <summary>
/// Two things CI finds by name, where nothing else notices when the name changes: the sample app a
/// batch failed on, and the test classes that run again on Valkey. No Docker.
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

    /// <summary>The file of a test class: every class of this project has one of its own, named after it.</summary>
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
