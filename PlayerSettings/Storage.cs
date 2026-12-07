using AnyBaseLib;
using Microsoft.Extensions.Logging;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Threading.Channels;

namespace PlayerSettings;

internal sealed class Storage
{
    private readonly record struct Operation(Action<DbConnection> Execute, Action? Failed = null);
    private readonly Channel<Operation> _commands = Channel.CreateUnbounded<Operation>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
    private readonly DatabaseParams _config;
    private readonly string _moduleDirectory;
    private readonly ILogger _logger;
    private readonly string _users;
    private readonly string _values;

    internal Storage(DatabaseParams config, string moduleDirectory, ILogger logger)
    {
        _config = config;
        _moduleDirectory = moduleDirectory;
        _logger = logger;
        _users = Quote(config.Table + "users");
        _values = Quote(config.Table + "values");

        // A new CSS AssemblyLoadContext must wait for writes accepted by the retiring instance.
        var domain = AppDomain.CurrentDomain;
        var key = "PlayerSettings.storage:" + moduleDirectory;
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnProcessExit(object? sender, EventArgs args)
        {
            Stop();
            if (!finished.Task.Wait(TimeSpan.FromSeconds(5)))
                _logger.LogWarning("PlayerSettings still has pending storage work at process exit");
        }

        domain.ProcessExit += OnProcessExit;
        Task previous;
        lock (domain)
        {
            previous = domain.GetData(key) as Task ?? Task.CompletedTask;
            domain.SetData(key, finished.Task);
        }

        Completion = Task.Run(async () =>
        {
            try
            {
                await previous.ConfigureAwait(false);
                await Run().ConfigureAwait(false);
            }
            finally
            {
                domain.ProcessExit -= OnProcessExit;
                lock (domain)
                {
                    finished.SetResult();
                    if (ReferenceEquals(domain.GetData(key), finished.Task))
                        domain.SetData(key, null);
                }
            }
        });
    }

    internal Task Completion { get; }
    internal void Stop() => _commands.Writer.TryComplete();

    internal void Load(ulong steamId, Action<Dictionary<string, string>?> completed)
    {
        void Notify(Dictionary<string, string>? values)
        {
            try
            {
                completed(values);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "PlayerSettings could not schedule the load callback");
            }
        }

        _commands.Writer.TryWrite(new Operation(connection =>
        {
            var userId = FindOrCreateUser(connection, steamId);
            using var command = Command(connection,
                $"SELECT `param`, `value` FROM {_values} WHERE `user_id` = @id", ("@id", userId));
            using var rows = command.ExecuteReader();
            var loaded = new Dictionary<string, string>(StringComparer.Ordinal);
            while (rows.Read())
                loaded[rows.GetString(0)] = rows.GetString(1);
            Notify(loaded);
        }, () => Notify(null)));
    }

    internal void Save(ulong steamId, string key, string value)
    {
        _commands.Writer.TryWrite(new Operation(connection =>
        {
            var userId = FindOrCreateUser(connection, steamId);
            using var update = Command(connection,
                $"UPDATE {_values} SET `value` = @value WHERE `user_id` = @id AND `param` = @key",
                ("@id", userId), ("@key", key), ("@value", value ?? ""));
            if (update.ExecuteNonQuery() != 0)
                return;

            OnInsert(connection, steamId, () =>
            {
                if (!_config.IsLocal() && update.ExecuteNonQuery() != 0)
                    return;
                using var insert = Command(connection,
                    $"INSERT INTO {_values} (`user_id`, `param`, `value`) " +
                    $"SELECT @id, @key, @value WHERE NOT EXISTS (SELECT 1 FROM {_values} WHERE `user_id` = @id AND `param` = @key)",
                    ("@id", userId), ("@key", key), ("@value", value ?? ""));
                insert.ExecuteNonQuery();
            });
        }));
    }

    private async Task Run()
    {
        DbConnection? connection = null;
        try
        {
            connection = TryOpenAndPrepare();
            await foreach (var command in _commands.Reader.ReadAllAsync().ConfigureAwait(false))
            {
                try
                {
                    connection ??= OpenAndPrepare();
                    try
                    {
                        command.Execute(connection);
                    }
                    catch (DbException ex) when (connection.State != ConnectionState.Open || ex.IsTransient)
                    {
                        // A MySQL session can expire while the queue is idle. Replay this
                        // idempotent operation before later writes are allowed through.
                        _logger.LogWarning(ex, "Retrying PlayerSettings operation on a fresh connection");
                        connection.Dispose();
                        connection = null;
                        connection = OpenAndPrepare();
                        command.Execute(connection);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "PlayerSettings storage operation failed");
                    // Reopen on the next operation after a broken connection or failed initialization.
                    if (connection is not null && connection.State != ConnectionState.Open)
                    {
                        connection.Dispose();
                        connection = null;
                    }
                    command.Failed?.Invoke();
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "PlayerSettings storage worker failed");
        }
        finally
        {
            try
            {
                connection?.Dispose();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "PlayerSettings could not close the storage connection");
            }
        }
    }

    private DbConnection? TryOpenAndPrepare()
    {
        try
        {
            return OpenAndPrepare();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "PlayerSettings database initialization failed");
            return null;
        }
    }

    private DbConnection OpenAndPrepare()
    {
        var local = _config.IsLocal();
        var sqlitePath = Path.Combine(_moduleDirectory, "settings");
        var connection = Open(_config, sqlitePath, local);
        try
        {
            var identity = local ? "AUTOINCREMENT" : "AUTO_INCREMENT";
            var engine = local ? "" : " ENGINE=InnoDB";
            Execute(connection, $"CREATE TABLE IF NOT EXISTS {_users} (`id` INTEGER PRIMARY KEY {identity}, `steam` VARCHAR(255) NOT NULL){engine}");
            Execute(connection, $"CREATE TABLE IF NOT EXISTS {_values} (`user_id` INT, `param` VARCHAR(255) NOT NULL, `value` VARCHAR(255) NOT NULL){engine}");
            if (local)
            {
                var index = Quote(_config.Table + "users_steam");
                Execute(connection, $"CREATE INDEX IF NOT EXISTS {index} ON {_users} (`steam`)");
                var valuesIndex = Quote(_config.Table + "values_user_param");
                Execute(connection, $"CREATE INDEX IF NOT EXISTS {valuesIndex} ON {_values} (`user_id`, `param`)");
            }
            else
            {
                EnsureMySqlIndex(connection, _config.Table + "users", "ps_steam", "steam", "`steam`(32)");
                EnsureMySqlIndex(connection, _config.Table + "values", "ps_user_param", "user_id,param", "`user_id`, `param`(160)");
                if (File.Exists(sqlitePath + ".sqlite"))
                {
                    using var count = Command(connection, $"SELECT 1 FROM {_users} LIMIT 1");
                    if (count.ExecuteScalar() is null)
                    {
                        using var source = Open(_config, sqlitePath, local: true);
                        Migrate.Copy(source, connection, _config.Table + "users", _config.Table + "values");
                    }
                }
            }

            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    private void EnsureMySqlIndex(DbConnection connection, string table, string index, string columns, string definition)
    {
        // Recognize an existing index by its leading columns, regardless of its name.
        using var check = Command(connection,
            "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics " +
            "WHERE table_schema = DATABASE() AND table_name = @table AND index_type = 'BTREE' GROUP BY index_name",
            ("@table", table));
        using (var rows = check.ExecuteReader())
        {
            while (rows.Read())
            {
                if (!rows.IsDBNull(0) && (rows.GetString(0) + ",").StartsWith(columns + ",", StringComparison.OrdinalIgnoreCase))
                    return;
            }
        }

        try
        {
            Execute(connection, $"CREATE INDEX {Quote(index)} ON {Quote(table)} ({definition})");
        }
        catch (DbException ex) when (connection.State == ConnectionState.Open)
        {
            // Existing installations can have a DML-only account, or another server
            // may have just created the same index. Settings remain usable in either case.
            _logger.LogWarning(ex, "Could not create PlayerSettings index {Index} on {Table}", index, table);
        }
    }

    private void OnInsert(DbConnection connection, ulong steamId, Action insert)
    {
        if (_config.IsLocal())
        {
            insert();
            return;
        }

        // Older schemas allow duplicate users and keys. Serialize only first inserts
        // across game servers without requiring a destructive uniqueness migration.
        var name = "PlayerSettings:" + steamId.ToString(CultureInfo.InvariantCulture);
        using var acquire = Command(connection, "SELECT GET_LOCK(@name, 5)", ("@name", name));
        if (Convert.ToInt32(acquire.ExecuteScalar(), CultureInfo.InvariantCulture) != 1)
            throw new TimeoutException("Timed out creating a PlayerSettings row");
        try
        {
            insert();
        }
        finally
        {
            if (connection.State == ConnectionState.Open)
            {
                using var release = Command(connection, "SELECT RELEASE_LOCK(@name)", ("@name", name));
                release.ExecuteScalar();
            }
        }
    }

    private long FindOrCreateUser(DbConnection connection, ulong steamId)
    {
        var steam = steamId.ToString(CultureInfo.InvariantCulture);
        using var select = Command(connection,
            $"SELECT `id` FROM {_users} WHERE `steam` = @steam ORDER BY `id` LIMIT 1", ("@steam", steam));
        var existing = select.ExecuteScalar();
        if (existing is not null)
            return Convert.ToInt64(existing, CultureInfo.InvariantCulture);

        OnInsert(connection, steamId, () =>
        {
            if (!_config.IsLocal() && select.ExecuteScalar() is not null)
                return;
            using var insert = Command(connection, $"INSERT INTO {_users} (`steam`) VALUES (@steam)", ("@steam", steam));
            insert.ExecuteNonQuery();
        });
        return Convert.ToInt64(select.ExecuteScalar() ?? throw new InvalidOperationException("User insert returned no ID"),
            CultureInfo.InvariantCulture);
    }

    private static DbConnection Open(DatabaseParams config, string sqlitePath, bool local)
    {
        var driver = CAnyBase.Base(local ? "sqlite" : "mysql");
        if (local)
            driver.Set(AnyBaseLib.Bases.CommitMode.AutoCommit, sqlitePath);
        else
            driver.Set(AnyBaseLib.Bases.CommitMode.AutoCommit, config.Name, config.Host, config.User, config.Password);

        var connection = driver.GetConn();
        try
        {
            if (!driver.Init())
                throw new InvalidOperationException("Could not initialize PlayerSettings database");
            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    internal static DbCommand Command(DbConnection connection, string sql, params (string Name, object Value)[] parameters)
    {
        var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
        {
            var parameter = command.CreateParameter();
            parameter.ParameterName = name;
            parameter.Value = value;
            command.Parameters.Add(parameter);
        }
        return command;
    }

    private static void Execute(DbConnection connection, string sql)
    {
        using var command = Command(connection, sql);
        command.ExecuteNonQuery();
    }

    internal static string Quote(string identifier) => "`" + identifier.Replace("`", "``") + "`";
}
