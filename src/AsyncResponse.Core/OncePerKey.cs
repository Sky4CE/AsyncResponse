namespace AsyncResponse;

/// <summary>
/// Tells the first time a key comes up from every later one, for what an operator is to read once and not at every
/// repetition.
/// </summary>
/// <param name="capacity">How many keys it remembers. Past that the oldest is forgotten, and would count as new again.</param>
internal sealed class OncePerKey(int capacity)
{
    private readonly HashSet<string> _known = new(StringComparer.Ordinal);
    private readonly Queue<string> _oldestFirst = new();

    /// <summary><c>true</c> for the first caller with this <paramref name="key"/>.</summary>
    public bool IsFirst(string key)
    {
        lock (_known)
        {
            if (!_known.Add(key))
                return false;

            _oldestFirst.Enqueue(key);
            if (_oldestFirst.Count > capacity)
                _known.Remove(_oldestFirst.Dequeue());
            return true;
        }
    }
}
