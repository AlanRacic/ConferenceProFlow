using System.Diagnostics;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace ConferenceProFlow.Analytics.Worker.Replay;

/// <summary>
/// A bounded retry for read-only OffsetFetch, never for Consume, SQL writes,
/// Commit or the entire replay. Unknown or incomplete offsets must not be
/// treated as an unused consumer group.
/// </summary>
internal static class KafkaReplayOffsetReader
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(250);

    internal static async Task<List<TopicPartitionOffset>> ReadAsync(
        Func<TimeSpan, List<TopicPartitionOffset>> fetch,
        TimeSpan budget, string group, string topic, ILogger logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fetch);
        var stopwatch = Stopwatch.StartNew();
        KafkaException? lastCoordinatorFailure = null;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var remaining = budget - stopwatch.Elapsed;
            if (remaining <= TimeSpan.Zero)
                break;
            try
            {
                // The native API is synchronous; its timeout is the remaining
                // budget, not a new full timeout for each attempt.
                var offsets = fetch(remaining);
                cancellationToken.ThrowIfCancellationRequested();
                return offsets;
            }
            catch (KafkaException ex) when (IsTransientCoordinatorFailure(ex))
            {
                lastCoordinatorFailure = ex;
                logger.LogWarning(ex,
                    "Replay OffsetFetch coordinator retry for group={Group}, topic={Topic}; code={Code}",
                    group, topic, ex.Error.Code);
                remaining = budget - stopwatch.Elapsed;
                if (remaining <= TimeSpan.Zero)
                    break;
                await Task.Delay(remaining < RetryDelay ? remaining : RetryDelay, cancellationToken);
            }
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new TimeoutException(
            $"Kafka coordinator did not answer replay OffsetFetch for group '{group}', topic '{topic}' within {budget.TotalSeconds:g} seconds. Replay cannot safely continue.",
            lastCoordinatorFailure);
    }

    private static bool IsTransientCoordinatorFailure(KafkaException exception)
    {
        if (exception.Error.IsFatal)
            return false;
        if (exception is TopicPartitionOffsetException partitionException)
        {
            // Never use a partial response. All failing partitions must have
            // a recognized non-fatal coordinator error to permit a retry.
            var errors = partitionException.Results.Where(x => x.Error.IsError).ToArray();
            return errors.Length > 0 && errors.All(x =>
                !x.Error.IsFatal && IsCoordinatorError(x.Error.Code));
        }
        return IsCoordinatorError(exception.Error.Code);
    }

    private static bool IsCoordinatorError(ErrorCode code) => code is
        ErrorCode.GroupCoordinatorNotAvailable or
        ErrorCode.GroupLoadInProgress or
        ErrorCode.NotCoordinatorForGroup or
        ErrorCode.Local_WaitCoord;
}
