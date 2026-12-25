namespace AsyncResponse;

/// <summary>
/// The last copies that this process has published of jobs it was delivered, each in place of the message it came with.
/// <para>
/// A copy is always stamped later than the message it replaces (<see cref="StampOf"/>). So a message that comes back because
/// its acknowledgement was lost can be told from what has taken its place, by any host and whatever its clock says, and
/// can go without another copy: a later one is with the broker, or has done its work, or a still later one has replaced it.
/// Copied again each time, it would leave as many chains of copies as there were such losses, and each would go on until the
/// job is done. Like this there is one for each process at most.
/// </para>
/// </summary>
/// <param name="capacity">How many copies it remembers. A message whose copy is forgotten is copied once more.</param>
internal sealed class JobCopies(int capacity)
{
    private readonly Dictionary<string, DateTime> _latest = new(StringComparer.Ordinal);
    private readonly Queue<(string Job, DateTime StampUtc)> _oldestFirst = new();

    /// <summary>
    /// The <see cref="WorkerJobEnvelope.NotBeforeUtc"/> of a copy: <paramref name="dueUtc"/>, but later than that of
    /// <paramref name="replaced"/> in any case, if only by the smallest step there is.
    /// </summary>
    public static DateTime StampOf(WorkerJobEnvelope replaced, DateTime dueUtc)
    {
        if (replaced.NotBeforeUtc is not { } stamp)
            return dueUtc;

        var next = FlowStateRetention.AddSaturating(WorkerJobExecutor.AsUtc(stamp), TimeSpan.FromTicks(1));
        return next > dueUtc ? next : dueUtc;
    }

    /// <summary>The broker has taken a copy of <paramref name="job"/> with this stamp.</summary>
    public void Note(string job, DateTime stampUtc)
    {
        lock (_latest)
        {
            if (_latest.TryGetValue(job, out var known) && known >= stampUtc)
                return;

            _latest[job] = stampUtc;
            _oldestFirst.Enqueue((job, stampUtc));
            if (_oldestFirst.Count <= capacity)
                return;

            var oldest = _oldestFirst.Dequeue();
            if (_latest[oldest.Job] == oldest.StampUtc) // else a later copy of that job is still among them
                _latest.Remove(oldest.Job);
        }
    }

    /// <summary>
    /// Whether a copy of <paramref name="job"/> was noted that is later than the message with <paramref name="stampUtc"/>. Not one
    /// that is as late: that may be the message itself. A message without a stamp is earlier than any copy.
    /// </summary>
    public bool HasLater(string job, DateTime? stampUtc)
    {
        lock (_latest)
            return _latest.TryGetValue(job, out var known) && (stampUtc is null || known > stampUtc);
    }
}
