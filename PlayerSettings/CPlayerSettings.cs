namespace PlayerSettings;

// One object per connection. Its identity also serves as the connection's generation token.
internal sealed class CPlayerSettings(uint entityHandle)
{
    internal uint EntityHandle { get; } = entityHandle;
    internal ulong? SteamId { get; set; }
    internal CancellationTokenSource LoadCancellation { get; } = new();
    private Dictionary<string, string> _values = new(StringComparer.Ordinal);
    private Dictionary<string, string>? _writesDuringLoad = new(StringComparer.Ordinal);

    internal IReadOnlyDictionary<string, string> WritesBeforeAuthorization => _writesDuringLoad!;

    internal string GetValue(string key, string defaultValue)
    {
        if (_values.TryGetValue(key, out var value) && value is not null)
            return value;

        _values[key] = defaultValue;
        return defaultValue;
    }

    internal void SetValue(string key, string value)
    {
        _values[key] = value;
        if (_writesDuringLoad is not null)
            _writesDuringLoad[key] = value;
    }

    internal void ApplyLoaded(Dictionary<string, string> loaded)
    {
        // Carry over remembered defaults only for keys absent from the database.
        foreach (var entry in _values)
            loaded.TryAdd(entry.Key, entry.Value);

        foreach (var entry in _writesDuringLoad!)
            loaded[entry.Key] = entry.Value;

        _values = loaded;
        FinishLoading();
    }

    internal void FinishLoading() => _writesDuringLoad = null;
}
