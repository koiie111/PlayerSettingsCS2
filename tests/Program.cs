using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;
using CounterStrikeSharp.API.Modules.Utils;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using PlayerSettings;

const ulong Steam = 76561197960265729;
const string Literal = "Р В РЎС“РЎРѓРЎРѓР С”Р С‘Р в„– ' \" \\ % {ARG} СЂСџРЉСџ";
var root = Directory.CreateTempSubdirectory("player-settings-checks-");
try
{
    var config = new DatabaseParams { Table = "qa_" };
    TestLifecycle(config, root.FullName);
    Console.WriteLine("PASS SQLite, delayed load, slot reuse, hooks, reconnect, hot reload and outage recovery");
    if (args.Length == 1)
    {
        TestMySql(args[0], root.FullName);
        Console.WriteLine("PASS MySQL migration (0, 1, 9, 10 rows), rollback, retry and persistence");
    }

    Benchmark(config, root.FullName);
    MeasureQueueLatency(config, root.FullName);
}
finally
{
    SqliteConnection.ClearAllPools();
    root.Delete(recursive: true);
}

static void TestLifecycle(DatabaseParams config, string directory)
{
    using var fixture = new SqliteConnection("Data Source=" + Path.Combine(directory, "settings.sqlite"));
    fixture.Open();
    Execute(fixture, "CREATE TABLE qa_users (id INTEGER PRIMARY KEY AUTOINCREMENT, steam TEXT NOT NULL)");
    Execute(fixture, "CREATE TABLE qa_values (user_id INT, param TEXT NOT NULL, value TEXT NOT NULL)");
    Execute(fixture, "INSERT INTO qa_users VALUES (77, '76561197960265729')");
    Execute(fixture, "INSERT INTO qa_values VALUES (77, 'menu', 'stored'), (77, 'legacy', 'old')");

    var first = Player(1, 1);
    var second = Player(1, 2);
    CCSPlayerController current = first;
    var callbacks = new ConcurrentQueue<Action>();
    var store = new Storage(config, directory, NullLogger.Instance);
    var api = new SettingsApi(store, NullLogger.Instance, callbacks.Enqueue, _ => current);
    api.Activate();

    var calls = new List<string>();
    Action<CCSPlayerController> repeated = _ => calls.Add("repeat");
    Action<CCSPlayerController>? self = null;
    self = _ => { calls.Add("self"); api.RemHook(self!); };
    api.AddHook(repeated);
    api.AddHook(self);
    api.AddHook(_ => throw new InvalidOperationException("test hook"));
    api.AddHook(repeated);
    api.RegisterTogglableSetting("mode", "old");
    api.RegisterSelectingSetting("mode", "new", new() { ["on"] = "On" });
    api.RegisterTogglableSetting("second", "Second");
    api.GetSettingItems().Clear();
    Check(api.GetSettingItems().Select(item => item.ViewName).SequenceEqual(["new", "Second"]), "setting registry");

    Check(api.GetPlayerSettingsValue(first, "early", "default") == "default", "first default");
    Check(api.GetPlayerSettingsValue(first, "early", "different") == "default", "remembered default");
    api.SetPlayerSettingsValue(first, "early", "default");
    Check(api.GetPlayerSettingsValue(first, "menu", "temporary") == "temporary", "temporary default");
    Check(api.GetPlayerSettingsValue(first, "read-only", "default") == "default", "read-only default");
    api.Authorize(first, Steam);
    api.Authorize(first, Steam);
    var publish = Take(callbacks);
    api.SetPlayerSettingsValue(first, "legacy", "first");
    api.SetPlayerSettingsValue(first, "legacy", Literal);
    publish();
    Check(api.GetPlayerSettingsValue(first, "menu", "") == "stored", "database overrides temporary default");
    Check(api.GetPlayerSettingsValue(first, "legacy", "") == Literal, "explicit change overrides stale result");
    Check(calls.SequenceEqual(["repeat", "self", "repeat"]), "hook order and exception isolation");
    api.RemHook(repeated);

    api.Disconnect(first.Slot);
    current = second;
    api.Authorize(second, Steam);
    var stale = Take(callbacks);
    api.Disconnect(second.Slot);
    current = Player(1, 3);
    stale();
    Check(calls.Count == 3, "stale slot callback discarded");
    api.Authorize(current, Steam + 1);
    Take(callbacks)();
    Check(api.GetPlayerSettingsValue(current, "legacy", "other") == "other", "no cross-player settings");

    api.Disconnect(current.Slot);
    current = Player(1, 4);
    api.Authorize(current, Steam);
    Take(callbacks)();
    Check(api.GetPlayerSettingsValue(current, "legacy", "") == Literal, "reconnect sees prior writes");
    api.SetPlayerSettingsValue(first, "legacy", "stale controller");
    Check(api.GetPlayerSettingsValue(current, "legacy", "") == Literal, "stale consumer handle cannot replace active session");
    Check(calls.Count == 3, "both registrations removed");

    api.SetPlayerSettingsValue(current, "reload", "retiring");
    api.Stop(hotReload: true);
    var replacementStore = new Storage(config, directory, NullLogger.Instance);
    var replacement = new SettingsApi(replacementStore, NullLogger.Instance, callbacks.Enqueue, _ => current);
    replacement.Activate();
    replacement.Authorize(current, Steam);
    api.SetPlayerSettingsValue(current, "reload", "replacement");
    Take(callbacks)();
    Check(api.GetPlayerSettingsValue(current, "reload", "") == "replacement", "old consumer forwards");
    Check(replacement.GetSettingItems().Count == 2, "registry survives reload");
    replacement.Stop(hotReload: false);
    store.Completion.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
    replacementStore.Completion.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();

    Check((string?)Scalar(fixture, "SELECT value FROM qa_values WHERE param='reload'") == "replacement", "reload persistence");
    Check((long?)Scalar(fixture, "SELECT COUNT(*) FROM qa_values WHERE user_id = -1 OR param = 'read-only'") == 0, "no invalid or default-only rows");
    Check((string?)Scalar(fixture, "SELECT value FROM qa_values WHERE param='early'") == "default", "explicit Set of default persisted");
    Console.WriteLine(Scalar(fixture, "EXPLAIN QUERY PLAN SELECT id FROM qa_users WHERE steam='76561197960265729' ORDER BY id LIMIT 1", 3));
    Console.WriteLine(Scalar(fixture, "EXPLAIN QUERY PLAN SELECT param,value FROM qa_values WHERE user_id=77", 3));

    var restored = Directory.CreateDirectory(Path.Combine(directory, "restored")).FullName;
    using (var backup = new SqliteConnection("Data Source=" + Path.Combine(restored, "settings.sqlite") + ";Pooling=False"))
    {
        backup.Open();
        fixture.BackupDatabase(backup);
    }

    var unavailable = Path.Combine(directory, "unavailable");
    var logger = new RetryLogger();
    var departing = Player(2, 1);
    var brokenStore = new Storage(config, unavailable, logger);
    var brokenApi = new SettingsApi(brokenStore, NullLogger.Instance, callbacks.Enqueue,
        slot => slot == current.Slot ? current : departing);
    brokenApi.Activate();
    var hookCount = 0;
    brokenApi.AddHook(_ => hookCount++);
    brokenApi.Authorize(current, Steam);
    logger.Retrying.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
    Check(callbacks.IsEmpty, "failed initialization does not publish a load");
    Check(brokenApi.GetPlayerSettingsValue(current, "legacy", "fallback") == "fallback", "default while unavailable");
    brokenApi.SetPlayerSettingsValue(current, "menu", "first choice");
    brokenApi.SetPlayerSettingsValue(current, "menu", "last choice");
    brokenApi.Authorize(departing, Steam + 2);
    brokenApi.Disconnect(departing.Slot);

    Directory.Move(restored, unavailable);
    Take(callbacks)();
    Check(hookCount == 1, "current session loads automatically after recovery");
    Check(brokenApi.GetPlayerSettingsValue(current, "legacy", "") == Literal, "stored value replaces fallback");
    Check(brokenApi.GetPlayerSettingsValue(current, "menu", "") == "last choice", "load preserves edits during outage");
    Check(Load(brokenStore, Steam)!["menu"] == "last choice", "recovery saves latest edit in queue order");
    Check(callbacks.IsEmpty, "successful recovery publishes once");
    brokenApi.Stop(false);
    Finish(brokenStore);
    using (var recoveredDb = new SqliteConnection("Data Source=" + Path.Combine(unavailable, "settings.sqlite")))
    {
        recoveredDb.Open();
        Check(Convert.ToInt32(Scalar(recoveredDb, $"SELECT COUNT(*) FROM qa_users WHERE steam='{Steam + 2}'")) == 0,
            "disconnected session does not load after recovery");
    }

    var unavailableWriter = Path.Combine(directory, "unavailable-writer");
    var writerLogger = new RetryLogger();
    var writer = new Storage(config, unavailableWriter, writerLogger);
    writer.Save(Steam, "failed-write", "retry this value");
    writerLogger.Retrying.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
    writer.Save(Steam, "menu", "first choice");
    writer.Save(Steam, "menu", "last choice");
    writer.Stop();
    var nextWriter = new Storage(config, unavailableWriter, NullLogger.Instance);
    Directory.CreateDirectory(unavailableWriter);
    var recovered = Load(nextWriter, Steam)!;
    Check(recovered["failed-write"] == "retry this value", "recovery replays the write that failed before reload");
    Check(recovered["menu"] == "last choice", "recovery preserves order for repeated writes");
    Finish(writer);
    Finish(nextWriter);

    var unavailableOnStop = Path.Combine(directory, "unavailable-on-stop");
    var stopLogger = new RetryLogger();
    var stoppingStore = new Storage(config, unavailableOnStop, stopLogger);
    stoppingStore.Save(Steam, "menu", "cannot save");
    stopLogger.Retrying.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
    Finish(stoppingStore);
}

static void TestMySql(string address, string root)
{
    using var target = new MySqlConnection($"Server=127.0.0.1;Port={address};User ID=root;Database=playersettings_checks;SslMode=None");
    target.Open();
    foreach (var count in new[] { 0, 1, 9, 10 })
    {
        string prefix = $"test{count}_";
        var directory = Directory.CreateDirectory(Path.Combine(root, prefix)).FullName;
        using var source = new SqliteConnection("Data Source=" + Path.Combine(directory, "settings.sqlite"));
        source.Open();
        Execute(source, $"CREATE TABLE {prefix}users (id INT, steam TEXT)");
        Execute(source, $"CREATE TABLE {prefix}values (user_id INT, param TEXT, value TEXT)");
        for (var index = 0; index < count; index++)
        {
            Execute(source, $"INSERT INTO {prefix}users VALUES ({100 + index}, '{Steam + (ulong)index}')");
            using var setting = Storage.Command(source, $"INSERT INTO {prefix}values VALUES ({100 + index}, 'legacy', @v)", ("@v", Literal));
            setting.ExecuteNonQuery();
        }

        var config = new DatabaseParams { Host = $"127.0.0.1:{address}", Name = "playersettings_checks", User = "root", Table = prefix };
        if (count == 9)
        {
            Execute(target, $"CREATE TABLE {prefix}users (id INT AUTO_INCREMENT PRIMARY KEY, steam VARCHAR(255) NOT NULL) ENGINE=InnoDB");
            Execute(target, $"CREATE TABLE {prefix}values (user_id INT, param VARCHAR(255) NOT NULL, value VARCHAR(255) NOT NULL) ENGINE=InnoDB");
            Execute(target, $"INSERT INTO {prefix}values VALUES (100,'orphan','keep')");
            var partial = new Storage(config, directory, NullLogger.Instance);
            Check(Load(partial, Steam) is null, "partial target rejected");
            Finish(partial);
            Check(Convert.ToInt32(Scalar(target, $"SELECT COUNT(*) FROM {prefix}users")) == 0, "orphan value never gains an owner");
            Check((string?)Scalar(target, $"SELECT value FROM {prefix}values") == "keep", "partial target preserved");
            Execute(target, $"DELETE FROM {prefix}values WHERE param='orphan'");
            Execute(target, $"CREATE TRIGGER reject_ninth BEFORE INSERT ON {prefix}values FOR EACH ROW " +
                "BEGIN IF NEW.user_id = 108 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture'; END IF; END");
            var failed = new Storage(config, directory, NullLogger.Instance);
            Check(Load(failed, Steam) is null, "failed migration is observable");
            Finish(failed);
            Check(Convert.ToInt32(Scalar(target, $"SELECT COUNT(*) FROM {prefix}users")) == 0, "users rolled back");
            Check(Convert.ToInt32(Scalar(target, $"SELECT COUNT(*) FROM {prefix}values")) == 0, "values rolled back");
            Execute(target, "DROP TRIGGER reject_ninth");
        }

        var store = new Storage(config, directory, NullLogger.Instance);
        var loaded = Load(store, Steam)!;
        Check(count == 0 ? loaded.Count == 0 : loaded["legacy"] == Literal, "MySQL load and migration");
        if (count != 0)
            Check(Convert.ToInt32(Scalar(target, $"SELECT MIN(id) FROM {prefix}users")) == 100, "preserved user IDs");
        store.Save(Steam, "choice", "A");
        store.Save(Steam, "choice", Literal);
        Finish(store);

        var restarted = new Storage(config, directory, NullLogger.Instance);
        Check(Load(restarted, Steam)!["choice"] == Literal, "MySQL latest write across restart");
        if (count == 10)
        {
            Execute(target, $"CREATE TRIGGER record_writer BEFORE INSERT ON {prefix}values FOR EACH ROW " +
                "SET NEW.value = IF(NEW.param = 'writer', CONNECTION_ID(), NEW.value)");
            restarted.Save(Steam, "writer", "");
            var writer = long.Parse(Load(restarted, Steam)!["writer"]);
            Execute(target, $"KILL CONNECTION {writer}");
            restarted.Save(Steam, "choice", "after idle disconnect");
            Check(Load(restarted, Steam)!["choice"] == "after idle disconnect", "first write after a broken connection");

            var other = new Storage(config, Path.Combine(root, "other-server"), NullLogger.Instance);
            for (ulong i = 1; i <= 20; i++)
            {
                restarted.Save(Steam + 100 + i, "shared", "one");
                other.Save(Steam + 100 + i, "shared", "two");
            }
            Finish(other);
        }
        Finish(restarted);
        Check(Convert.ToInt32(Scalar(target, $"SELECT COUNT(*) FROM {prefix}users")) == Math.Max(1, count) + (count == 10 ? 20 : 0),
            "nonempty target skips migration and two servers share one user row");
        if (count == 10)
            Check(Convert.ToInt32(Scalar(target, $"SELECT COUNT(*) FROM {prefix}values WHERE param='shared'")) == 20,
                "two servers share one setting row");
        Check(Convert.ToInt32(Scalar(target, "SELECT COUNT(*) FROM information_schema.statistics " +
            $"WHERE table_schema=DATABASE() AND ((table_name='{prefix}users' AND index_name='ps_steam') " +
            $"OR (table_name='{prefix}values' AND index_name='ps_user_param'))")) == 3, "MySQL lookup indexes");
    }
}

static void Benchmark(DatabaseParams config, string directory)
{
    var store = new Storage(config, directory, NullLogger.Instance);
    var players = Enumerable.Range(1, 24).Select(slot => Player(slot, 16_000)).ToArray();
    var firstSlot = players[0];
    var api = new SettingsApi(store, NullLogger.Instance, _ => { }, slot => slot == 0 ? firstSlot : players[slot]);
    api.Activate();
    var history = new List<CCSPlayerController>();
    var value = new CPlayerSettings(1);
    value.GetValue("setting", "default");

    foreach (var count in new[] { 0, 1_000, 10_000 })
    {
        while (history.Count < count)
        {
            var player = Player(1, history.Count + 1);
            history.Add(player);
            firstSlot = player;
            api.GetPlayerSettingsValue(player, "setting", "default");
            api.Disconnect(player.Slot);
        }

        firstSlot = players[0];
        var baseline = history.Concat(players).ToArray();
        foreach (var player in players)
            api.GetPlayerSettingsValue(player, "setting", "default");

        // Replicate the 0.9.4 FindUser scan and cached Get with real CSS handle equality.
        Measure("baseline scan", count, index =>
        {
            var player = players[index % players.Length];
            foreach (var previous in baseline)
                if (previous == player)
                    return value.GetValue("setting", "default");
            throw new InvalidOperationException();
        });
        Measure("branch API", count, index =>
            api.GetPlayerSettingsValue(players[index % players.Length], "setting", "default"));
    }

    api.Stop(false);
    Finish(store);
}

static void MeasureQueueLatency(DatabaseParams config, string root)
{
    foreach (var size in new[] { 1, 24 })
    foreach (var delay in new[] { 0, 100 })
    for (var run = 1; run <= 3; run++)
    {
        var path = Directory.CreateDirectory(Path.Combine(root, $"latency-{size}-{delay}-{run}")).FullName;
        var store = new Storage(config, path, NullLogger.Instance);
        Check(Load(store, Steam) is not null, "warm startup");
        using var fixture = new SqliteConnection("Data Source=" + Path.Combine(path, "settings.sqlite"));
        fixture.Open();
        using var blocker = delay == 0 ? null : fixture.BeginTransaction();
        var players = Enumerable.Range(1, size).Select(index => Player(index, 1)).ToArray();
        var frames = new ConcurrentQueue<Action>();
        var api = new SettingsApi(store, NullLogger.Instance, frames.Enqueue, slot => players[slot]);
        api.Activate();
        var notified = 0;
        api.AddHook(_ => notified++);
        var worstAuth = TimeSpan.Zero;
        var worstSet = TimeSpan.Zero;
        long start = Stopwatch.GetTimestamp();
        for (var index = 0; index < size; index++)
        {
            long callbackStart = Stopwatch.GetTimestamp();
            api.Authorize(players[index], Steam + (ulong)index + 1);
            worstAuth = Max(worstAuth, Stopwatch.GetElapsedTime(callbackStart));
            callbackStart = Stopwatch.GetTimestamp();
            api.SetPlayerSettingsValue(players[index], "menu", Literal);
            worstSet = Max(worstSet, Stopwatch.GetElapsedTime(callbackStart));
        }

        if (blocker is not null)
        {
            Thread.Sleep(delay);
            Check(frames.IsEmpty, "no completed load while SQLite writer is blocked");
            blocker.Rollback();
        }

        for (var index = 0; index < size; index++)
            Take(frames)();
        var ready = Stopwatch.GetElapsedTime(start);
        api.Stop(false);
        Finish(store);
        var saved = Stopwatch.GetElapsedTime(start);
        Check(frames.IsEmpty && notified == size, "one frame and one hook per player");
        Check(Convert.ToInt32(Scalar(fixture, "SELECT COUNT(*) FROM qa_values")) == size, "all writes completed");
        Console.WriteLine($"queue users={size} hold={delay}ms run={run}: authorize max={worstAuth.TotalMilliseconds:F3}ms, " +
            $"Set max={worstSet.TotalMilliseconds:F3}ms, ready={ready.TotalMilliseconds:F1}ms, " +
            $"saved={saved.TotalMilliseconds:F1}ms, frames={size}, hooks={notified}");
    }

    static TimeSpan Max(TimeSpan a, TimeSpan b) => a > b ? a : b;
}

static void Measure(string name, int count, Func<int, string> action)
{
    const int operations = 40_000;
    for (var i = 0; i < operations; i++)
        action(i);

    for (var run = 1; run <= 3; run++)
    {
        var durations = new long[operations];
        var bytesBefore = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < operations; i++)
        {
            var start = Stopwatch.GetTimestamp();
            action(i);
            durations[i] = Stopwatch.GetTimestamp() - start;
        }
        var bytes = GC.GetAllocatedBytesForCurrentThread() - bytesBefore;
        Array.Sort(durations);
        double Ns(int index) => durations[index] * 1e9 / Stopwatch.Frequency;
        Console.WriteLine($"{name}, history={count}, run={run}, n={operations} p50={Ns(operations / 2):F0}ns " +
            $"p95={Ns(operations * 95 / 100):F0}ns p99={Ns(operations * 99 / 100):F0}ns " +
            $"max={Ns(operations - 1):F0}ns bytes={bytes}");
    }
}

static CCSPlayerController Player(int index, int serial)
{
    // Use real CSS managed handle equality without invoking engine natives.
    var player = (CCSPlayerController)RuntimeHelpers.GetUninitializedObject(typeof(CCSPlayerController));
    typeof(NativeEntity).GetField("<EntityHandle>k__BackingField", BindingFlags.Instance | BindingFlags.NonPublic)!
        .SetValue(player, new CEntityHandle(((uint)serial << Utilities.MaxEdictBits) | (uint)index));
    return player;
}

static Action Take(ConcurrentQueue<Action> callbacks)
{
    var watch = Stopwatch.StartNew();
    while (watch.Elapsed < TimeSpan.FromSeconds(10))
    {
        if (callbacks.TryDequeue(out var callback))
            return callback;
        Thread.Sleep(1);
    }
    throw new TimeoutException("No frame callback was queued");
}

static Dictionary<string, string>? Load(Storage store, ulong steamId)
{
    var done = new TaskCompletionSource<Dictionary<string, string>?>(TaskCreationOptions.RunContinuationsAsynchronously);
    store.Load(steamId, values => done.SetResult(values));
    return done.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
}

static void Finish(Storage store)
{
    store.Stop();
    store.Completion.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
}

static void Execute(DbConnection db, string sql)
{
    using var command = Storage.Command(db, sql);
    command.ExecuteNonQuery();
}

static object? Scalar(DbConnection db, string sql, int column = 0)
{
    using var command = Storage.Command(db, sql);
    using var reader = command.ExecuteReader();
    return reader.Read() ? reader.GetValue(column) : null;
}

static void Check(bool success, string scenario)
{
    if (!success)
        throw new InvalidOperationException(scenario);
}

sealed class RetryLogger : ILogger
{
    internal TaskCompletionSource Retrying { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        if (logLevel == LogLevel.Warning && formatter(state, exception).Contains("retrying the queued operation"))
            Retrying.TrySetResult();
    }
}
