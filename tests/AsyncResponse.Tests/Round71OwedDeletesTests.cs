using AsyncResponse.Testing;
using Xunit;

namespace AsyncResponse.Tests;

/// <summary>
/// Round 71, the list in which a channel keeps the recovery registrations of waits that are over and whose delete has
/// failed (<see cref="OwedDeletes"/>): when they are due, what is dropped, and what is said about it.
/// </summary>
public sealed class Round71OwedDeletesTests
{
    private static readonly TimeSpan Week = TimeSpan.FromDays(7);

    private readonly VirtualTimeProvider _clock = new();
    private readonly CollectingLogger _logger = new();
    private readonly OwedDeletes _owed;

    public Round71OwedDeletesTests() => _owed = new OwedDeletes(_logger, "Test", _clock);

    /// <summary>One, two, four, eight and then ten seconds, for as long as the deletes go on failing.</summary>
    [Fact]
    public void WhileTheDeletesFail_ThePauseGrows_ToTenSeconds()
    {
        Assert.Null(_owed.UntilDue);
        _owed.Add("corr", Guid.NewGuid(), Week);

        foreach (var pause in new[] { 1, 2, 4, 8, 10, 10, 10 })
        {
            Assert.Equal(TimeSpan.FromSeconds(pause), _owed.UntilDue);
            _clock.Advance(TimeSpan.FromSeconds(pause) - TimeSpan.FromMilliseconds(1));
            Assert.Empty(_owed.TakeDue());

            _clock.Advance(TimeSpan.FromMilliseconds(1));
            Assert.Equal(TimeSpan.Zero, _owed.UntilDue);
            var taken = _owed.TakeDue();
            Assert.Equal("corr", Assert.Single(taken).CorrelationId);
            Assert.Equal(0, _owed.Count);
            Assert.Null(_owed.UntilDue);
            _owed.PutBack(taken);
            Assert.Equal(1, _owed.Count);
        }
    }

    /// <summary>The channel has learned that its store is back: the pause does not count, and the next failure starts with a short one.</summary>
    [Fact]
    public void WhenTheStoreIsBack_AllAreTakenAtOnce_AndTheNextPauseIsShortAgain()
    {
        _owed.Add("first", Guid.NewGuid(), Week);
        for (var i = 0; i < 6; i++)
            _owed.PutBack(_owed.TakeAll());
        _owed.Add("second", Guid.NewGuid(), Week);
        Assert.Empty(_owed.TakeDue());

        Assert.Equal(["first", "second"], _owed.TakeAll().Select(owed => owed.CorrelationId));
        _owed.PutBack([]);
        Assert.Null(_owed.UntilDue);
        Assert.Empty(_owed.TakeAll());

        _owed.Add("third", Guid.NewGuid(), Week);
        Assert.Equal(OwedDeletes.FirstPause, _owed.UntilDue);
    }

    /// <summary>A wait that ends while a round is on its way is not lost with it, whatever becomes of the round.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void WhatIsAddedDuringARound_StaysInTheList(bool theRoundFails)
    {
        _owed.Add("first", Guid.NewGuid(), Week);
        var round = _owed.TakeAll();
        _owed.Add("second", Guid.NewGuid(), Week);
        Assert.NotNull(_owed.UntilDue);

        _owed.PutBack(theRoundFails ? round : []);

        Assert.NotNull(_owed.UntilDue);
        Assert.Equal(theRoundFails ? ["first", "second"] : ["second"], _owed.TakeAll().Select(owed => owed.CorrelationId));
    }

    /// <summary>The store has dropped it by itself, so nobody has to delete it any more.</summary>
    [Fact]
    public void ARegistrationThatHasExpired_IsNotTried()
    {
        _owed.Add("short", Guid.NewGuid(), TimeSpan.FromMinutes(1));
        _owed.Add("long", Guid.NewGuid(), Week);
        _owed.PutBack(_owed.TakeAll());

        _clock.Advance(TimeSpan.FromMinutes(1));

        Assert.Equal("long", Assert.Single(_owed.TakeDue()).CorrelationId);
        _owed.PutBack([]);
        Assert.Null(_owed.UntilDue);
        Assert.Equal(0, _owed.Count);
    }

    /// <summary>An outage in which very many waits end: the list keeps the newest and says once that it gives up the others.</summary>
    [Fact]
    public void AFullList_GivesUpTheOldest_AndSaysSoOncePerOutage()
    {
        void Overflow(int by)
        {
            for (var i = 0; i < OwedDeletes.Capacity + by; i++)
                _owed.Add($"corr-{i}", Guid.NewGuid(), Week);
        }

        Overflow(by: 0);
        Assert.Empty(_logger.Messages);
        _owed.PutBack([]);
        _owed.TakeAll();

        Overflow(by: 3);
        Assert.Equal(OwedDeletes.Capacity, _owed.Count);
        Assert.Contains("Test channel could not delete the recovery registrations", Assert.Single(_logger.Messages), StringComparison.Ordinal);

        // A round that fails puts the older ones back, in front of the one that has come meanwhile.
        var round = _owed.TakeAll();
        Assert.Equal("corr-3", round[0].CorrelationId);
        _owed.Add("newest", Guid.NewGuid(), Week);
        _owed.PutBack(round);
        Assert.Equal(OwedDeletes.Capacity, _owed.Count);
        Assert.Single(_logger.Messages);

        round = _owed.TakeAll();
        Assert.Equal(("corr-4", "newest"), (round[0].CorrelationId, round[^1].CorrelationId));

        // The store has worked in between: the next time is another outage.
        _owed.PutBack([]);
        Overflow(by: 1);
        Assert.Equal(2, _logger.Messages.Count);
    }

    /// <summary>The save of these failed as well, so hardly any exists. They stand behind the others and make room for them, without a word.</summary>
    [Fact]
    public void RegistrationsThatMayNotExist_MakeRoomFirst()
    {
        _owed.Add("ended", Guid.NewGuid(), Week);
        for (var i = 0; i < OwedDeletes.Capacity + 5; i++)
            _owed.Add($"try-{i}", Guid.NewGuid(), Week, mayNotExist: true);

        // Also after a round in which nothing got through.
        for (var round = 0; round < 2; round++)
        {
            Assert.Equal(OwedDeletes.Capacity, _owed.Count);
            var taken = _owed.TakeAll();
            Assert.Equal(["ended", "try-6", "try-7"], taken.Take(3).Select(owed => owed.CorrelationId));
            _owed.PutBack(taken);
        }

        for (var i = 1; i < OwedDeletes.Capacity; i++)
            _owed.Add($"ended-{i}", Guid.NewGuid(), Week);
        Assert.Equal(["ended", "ended-1"], _owed.TakeAll().Take(2).Select(owed => owed.CorrelationId));
        Assert.Empty(_logger.Messages);
    }

    /// <summary>What makes room by having expired is no loss, and no reason for a warning.</summary>
    [Fact]
    public void AFullListOfExpiredOnes_IsNotReported()
    {
        for (var i = 0; i < OwedDeletes.Capacity; i++)
            _owed.Add("old", Guid.NewGuid(), TimeSpan.FromSeconds(30));
        _clock.Advance(TimeSpan.FromSeconds(30));
        _owed.Add("new", Guid.NewGuid(), Week);

        Assert.Empty(_logger.Messages);
        Assert.Equal("new", Assert.Single(_owed.TakeAll()).CorrelationId);
    }

    /// <summary>The caller is the clean-up of a wait: a logging provider that throws must not end it.</summary>
    [Fact]
    public void ALoggerThatThrows_ChangesNothing()
    {
        _logger.ThrowOnMessageContaining = "recovery registrations";
        for (var i = 0; i <= OwedDeletes.Capacity; i++)
            _owed.Add($"corr-{i}", Guid.NewGuid(), Week);

        Assert.Equal(OwedDeletes.Capacity, _owed.Count);
        Assert.Single(_logger.Messages);
    }
}
