using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;
using CounterStrikeSharp.API.Core.Capabilities;
using CounterStrikeSharp.API.Modules.Entities;
using System.Text.Json.Serialization;

namespace PlayerSettings;

public class PluginConfig : BasePluginConfig
{
    [JsonPropertyName("DatabaseParams")]
    public DatabaseParams DatabaseParams { get; set; } = new();
}

public class PlayerSettingsCore : BasePlugin, IPluginConfig<PluginConfig>
{
    private SettingsApi? _api;
    private static readonly PluginCapability<ISettingsApi?> Capability = new("settings:nfcore");
    private const string ProviderKey = "PlayerSettings.settings:nfcore.registered";

    public PluginConfig Config { get; set; } = new();
    public void OnConfigParsed(PluginConfig config) => Config = config;

    public override string ModuleName => "PlayerSettings [Core]";
    public override string ModuleVersion => "0.9.4-perf.2";
    public override string ModuleAuthor => "Nick Fox";
    public override string ModuleDescription => "One storage for player's settings (aka ClientCookies)";

    public override void Load(bool hotReload)
    {
        // Some CSS versions resolve two paths to the same DLL as distinct plugins.
        // A second live worker would wait indefinitely for the first one to unload.
        if (SettingsApi.GetActive() is not null)
            throw new InvalidOperationException("PlayerSettings is already loaded. Reload the existing plugin.");

        var api = new SettingsApi(new Storage(Config.DatabaseParams, ModuleDirectory, Logger), Logger,
            Server.NextFrame, slot => Utilities.GetPlayerFromSlot(slot) is { IsValid: true } player ? player : null);
        _api = api;
        api.Activate();

        // CSS 1.0.365 keeps capability suppliers and returns the first one.
        if (AppDomain.CurrentDomain.GetData(ProviderKey) is null)
        {
            Capabilities.RegisterPluginCapability(Capability, SettingsApi.GetActive);
            AppDomain.CurrentDomain.SetData(ProviderKey, true);
        }

        RegisterListener<Listeners.OnClientAuthorized>(OnClientAuthorized);
        RegisterListener<Listeners.OnClientDisconnect>(api.Disconnect);
        // A manual css_plugins load also passes hotReload=false on a running map.
        Server.NextFrame(() =>
        {
            if (_api != api)
                return;
            foreach (var player in Utilities.GetPlayers())
            {
                if (IsHuman(player) && player.AuthorizedSteamID is { } steamId)
                    api.Authorize(player, steamId.SteamId64);
            }
        });
    }

    public override void Unload(bool hotReload)
    {
        _api?.Stop(hotReload);
        _api = null;
    }

    private void OnClientAuthorized(int slot, SteamID steamId)
    {
        var player = Utilities.GetPlayerFromSlot(slot);
        if (IsHuman(player))
            _api?.Authorize(player!, steamId.SteamId64);
    }

    private static bool IsHuman(CCSPlayerController? player) =>
        player is { IsValid: true, IsBot: false, IsHLTV: false };
}

public struct DatabaseParams
{
    public string Host { get; set; }
    public string Name { get; set; }
    public string User { get; set; }
    public string Password { get; set; }
    public string Table { get; set; }

    public DatabaseParams()
    {
        Host = "127.0.0.1:3306";
        Name = "";
        User = "";
        Password = "";
        Table = "settings_";
    }

    public bool IsLocal() =>
        (Host == "127.0.0.1:3306" && Name == "" && User == "" && Password == "") || Host == "";
}
