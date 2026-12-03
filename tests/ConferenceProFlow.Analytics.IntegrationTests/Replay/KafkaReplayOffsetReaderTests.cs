using Confluent.Kafka;
using ConferenceProFlow.Analytics.Worker.Replay;
using Microsoft.Extensions.Logging.Abstractions;

namespace ConferenceProFlow.Analytics.IntegrationTests.Replay;

// Pure policy tests: no Kafka broker, SQL server or test container needed.
public sealed class KafkaReplayOffsetReaderTests
{
    private const string Topic = "test-topic";
    private const string Group = "conferenceproflow.analytics.replay.test";
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    private static Task<List<TopicPartitionOffset>> ReadAsync(
        Func<TimeSpan, List<TopicPartitionOffset>> fetch,
        TimeSpan? budget = null, CancellationToken ct = default) =>
        KafkaReplayOffsetReader.ReadAsync(fetch, budget ?? Budget, Group, Topic, NullLogger.Instance, ct);

    private static List<TopicPartitionOffset> Committed() =>
        [new TopicPartitionOffset(Topic, new Partition(0), new Offset(7)),
         new TopicPartitionOffset(Topic, new Partition(1), Offset.Unset)];

    [Fact]
    public async Task SuccessfulRead_ReturnsActualOffsetsWithoutRetry()
    {
        var expected = Committed();
        var calls = 0;
        var actual = await ReadAsync(_ => { calls++; return expected; }, ct: TestContext.Current.CancellationToken);
        Assert.Same(expected, actual);
        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData(ErrorCode.GroupCoordinatorNotAvailable)]
    [InlineData(ErrorCode.GroupLoadInProgress)]
    [InlineData(ErrorCode.NotCoordinatorForGroup)]
    [InlineData(ErrorCode.Local_WaitCoord)]
    public async Task CoordinatorError_RetriesReadWithinOriginalBudget(ErrorCode code)
    {
        var expected = Committed();
        var timeouts = new List<TimeSpan>();
        var actual = await ReadAsync(timeout =>
        {
            timeouts.Add(timeout);
            if (timeouts.Count == 1)
                throw new KafkaException(new Error(code));
            return expected;
        }, ct: TestContext.Current.CancellationToken);
        Assert.Same(expected, actual);
        Assert.Equal(2, timeouts.Count);
        Assert.True(timeouts[0] <= Budget);
        Assert.True(timeouts[1] > TimeSpan.Zero && timeouts[1] < timeouts[0]);
    }

    [Fact]
    public async Task PartitionCoordinatorError_RetriesWholeReadNotPartialResult()
    {
        var expected = Committed();
        var calls = 0;
        var actual = await ReadAsync(_ =>
        {
            if (++calls == 1)
                throw new TopicPartitionOffsetException(
                    [new TopicPartitionOffsetError(expected[0], new Error(ErrorCode.NoError)),
                     new TopicPartitionOffsetError(expected[1], new Error(ErrorCode.NotCoordinatorForGroup))]);
            return expected;
        }, ct: TestContext.Current.CancellationToken);
        Assert.Same(expected, actual);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task MixedPartitionErrors_AreNotRetried()
    {
        var offsets = Committed();
        var failure = new TopicPartitionOffsetException(
            [new TopicPartitionOffsetError(offsets[0], new Error(ErrorCode.NotCoordinatorForGroup)),
             new TopicPartitionOffsetError(offsets[1], new Error(ErrorCode.GroupAuthorizationFailed))]);
        var calls = 0;
        var actual = await Assert.ThrowsAsync<TopicPartitionOffsetException>(() =>
            ReadAsync(_ => { calls++; throw failure; }, ct: TestContext.Current.CancellationToken));
        Assert.Same(failure, actual);
        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData(ErrorCode.GroupAuthorizationFailed, false)]
    [InlineData(ErrorCode.Local_TimedOut, false)]
    [InlineData(ErrorCode.NotCoordinatorForGroup, true)]
    public async Task PermanentTimeoutOrFatalError_IsNotRetried(ErrorCode code, bool fatal)
    {
        var failure = new KafkaException(new Error(code, "injected test error", fatal));
        var calls = 0;
        var actual = await Assert.ThrowsAsync<KafkaException>(() =>
            ReadAsync(_ => { calls++; throw failure; }, ct: TestContext.Current.CancellationToken));
        Assert.Same(failure, actual);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task CancellationDuringRetry_StopsWithoutSecondRead()
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var calls = 0;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ReadAsync(_ =>
        {
            calls++;
            cts.Cancel();
            throw new KafkaException(new Error(ErrorCode.NotCoordinatorForGroup));
        }, ct: cts.Token));
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task CoordinatorBudgetExhausted_FailsWithOriginalCause()
    {
        var failure = new KafkaException(new Error(ErrorCode.NotCoordinatorForGroup));
        var actual = await Assert.ThrowsAsync<TimeoutException>(() =>
            ReadAsync(_ => throw failure, budget: TimeSpan.FromSeconds(1), ct: TestContext.Current.CancellationToken));
        Assert.Same(failure, actual.InnerException);
        Assert.Contains(Group, actual.Message);
        Assert.Contains(Topic, actual.Message);
    }
}
