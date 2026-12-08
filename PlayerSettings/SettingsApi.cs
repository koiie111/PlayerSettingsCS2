using CounterStrikeSharp.API.Core;
using Microsoft.Extensions.Logging;

namespace PlayerSettings;

// The API, its subscriptions, and its session caches are owned by the game thread.
internal sealed class SettingsApi(Storage storage, ILogger logger,
    Action<Action> schedule, Func<int, CCSPlayerController?> getPlayer) : ISettingsApi
{
    private const string ActiveKey = "PlayerSettings.settings:nfcore.active";
    private const string RegistrationsKey = "PlayerSettings.settings:nfcore.registrations";

    private readonly Dictionary<int, CPlayerSettings> _sessions = new();
    private List<Action<CCSPlayerController>> _hooks = new();
    private List<SettingItem> _items = new();
    private volatile bool _active;

    internal static ISettingsApi? GetActive() =>
        AppDomain.CurrentDomain.GetData(ActiveKey) as ISettingsApi;

    internal void Activate()
    {
        if (AppDomain.CurrentDomain.GetData(RegistrationsKey) is
            ValueTuple<List<Action<CCSPlayerController>>, List<SettingItem>> previous)
        {
            (_hooks, _items) = previous;
            AppDomain.CurrentDomain.SetData(RegistrationsKey, null);
        }

        _active = true;
        AppDomain.CurrentDomain.SetData(ActiveKey, this);
    }

    internal void Stop(bool hotReload)
    {
        _active = false;
        foreach (var session in _sessions.Values)
            session.LoadCancellation.Cancel();
        _sessions.Clear();
        AppDomain.CurrentDomain.SetData(ActiveKey, null);
        if (hotReload)
            AppDomain.CurrentDomain.SetData(RegistrationsKey, (_hooks, _items));
        _hooks = new();
        _items = new();
        storage.Stop();
    }

    public string GetPlayerSettingsValue(CCSPlayerController player, string param, string default_value)
    {
        if (!_active)
            return GetActive()?.GetPlayerSettingsValue(player, param, default_value) ?? default_value;

        var session = GetSession(player);
        return session is null ? default_value : session.GetValue(param, default_value);
    }

    public void SetPlayerSettingsValue(CCSPlayerController player, string param, string value)
    {
        if (!_active)
        {
            GetActive()?.SetPlayerSettingsValue(player, param, value);
            return;
        }

        var session = GetSession(player);
        if (session is null)
            return;

        session.SetValue(param, value);
        if (session.SteamId is { } steamId)
            storage.Save(steamId, param, value);
    }

    private CPlayerSettings? GetSession(CCSPlayerController player)
    {
        var handle = player.EntityHandle;
        var slot = (int)handle.Index - 1;
        var rawHandle = handle.Raw;
        if (_sessions.TryGetValue(slot, out var session) && session.EntityHandle == rawHandle)
            return session;

        // A consumer may still hold a controller from the previous occupant of this slot.
        if (getPlayer(slot)?.EntityHandle.Raw != rawHandle)
            return null;

        session?.LoadCancellation.Cancel();
        return _sessions[slot] = new CPlayerSettings(rawHandle);
    }

    internal void Disconnect(int slot)
    {
        if (_sessions.Remove(slot, out var session))
            session.LoadCancellation.Cancel();
    }

    internal void Authorize(CCSPlayerController player, ulong steamId)
    {
        var session = GetSession(player);
        if (session is null || session.SteamId.HasValue)
            return;

        session.SteamId = steamId;
        foreach (var entry in session.WritesBeforeAuthorization)
            storage.Save(steamId, entry.Key, entry.Value);

        var slot = player.Slot;
        var cancellation = session.LoadCancellation.Token;
        storage.Load(steamId, values =>
        {
            if (_active && !cancellation.IsCancellationRequested)
                schedule(() => Publish(slot, session, values));
        }, cancellation);
    }

    private void Publish(int slot, CPlayerSettings session, Dictionary<string, string>? values)
    {
        if (!IsCurrent(slot, session))
            return;

        var player = getPlayer(slot);
        if (player is null || player.EntityHandle.Raw != session.EntityHandle)
            return;

        if (values is null)
        {
            session.FinishLoading();
            return;
        }

        session.ApplyLoaded(values);
        foreach (var hook in _hooks.ToArray())
        {
            if (!IsCurrent(slot, session))
                break;

            try
            {
                hook(player);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "PlayerSettings load hook failed for slot {Slot}", slot);
            }
        }
    }

    private bool IsCurrent(int slot, CPlayerSettings session) =>
        _active && _sessions.TryGetValue(slot, out var current) && ReferenceEquals(current, session);

    public void AddHook(Action<CCSPlayerController> action)
    {
        if (_active)
            _hooks.Add(action);
        else
            GetActive()?.AddHook(action);
    }

    public void RemHook(Action<CCSPlayerController> action)
    {
        if (_active)
            _hooks.RemoveAll(hook => hook == action);
        else
            GetActive()?.RemHook(action);
    }

    public void RegisterTogglableSetting(string name, string viewName)
    {
        if (!_active)
        {
            GetActive()?.RegisterTogglableSetting(name, viewName);
            return;
        }

        SettingItems.Add(_items, new SettingItem(SettingType.Togglable, name, viewName));
    }

    public void RegisterSelectingSetting(string name, string viewName, Dictionary<string, string> values)
    {
        if (!_active)
        {
            GetActive()?.RegisterSelectingSetting(name, viewName, values);
            return;
        }

        SettingItems.Add(_items, new SettingItem(SettingType.Selecting, name, viewName, values));
    }

    public List<SettingItem> GetSettingItems() =>
        _active ? new(_items) : GetActive()?.GetSettingItems() ?? new();
}
