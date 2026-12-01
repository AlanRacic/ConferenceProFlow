using ConferenceProFlow.Registration.Api.Infrastructure.Outbox;
using Xunit;

namespace ConferenceProFlow.Registration.UnitTests.Infrastructure.Outbox;

public sealed class OutboxPollingPolicyTests
{
    [Theory]
    [InlineData(0, 20, false, false)]
    [InlineData(1, 20, false, false)]
    [InlineData(19, 20, false, false)]
    [InlineData(20, 20, false, true)]
    [InlineData(20, 20, true, false)]
    [InlineData(19, 20, true, false)]
    public void ShouldContinueImmediately_OnlyForHealthyFullBatch(
        int fetchedCount, int batchSize, bool hadPublishFailure, bool expected)
    {
        Assert.Equal(expected, OutboxPublisherService.ShouldContinueImmediately(
            fetchedCount, batchSize, hadPublishFailure));
    }
}
