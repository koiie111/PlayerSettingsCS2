using System.Data.Common;

namespace PlayerSettings;

internal static class Migrate
{
    internal static void Copy(DbConnection source, DbConnection target, string usersName, string valuesName)
    {
        using var schema = Storage.Command(source,
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = @name COLLATE NOCASE", ("@name", usersName));
        if (schema.ExecuteScalar() is null)
            return;

        var users = Storage.Quote(usersName);
        var values = Storage.Quote(valuesName);
        using var snapshot = source.BeginTransaction();
        using var usersCommand = Storage.Command(source, $"SELECT `id`, `steam` FROM {users}");
        usersCommand.Transaction = snapshot;
        using var userRows = usersCommand.ExecuteReader();
        if (!userRows.Read())
            return;

        using var engines = Storage.Command(target,
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() " +
            "AND table_name IN (@users, @values) AND engine = 'InnoDB'",
            ("@users", usersName), ("@values", valuesName));
        if (Convert.ToInt32(engines.ExecuteScalar()) != 2)
            throw new InvalidOperationException("PlayerSettings migration requires transactional InnoDB tables");

        using var transaction = target.BeginTransaction();
        using var existingValues = Storage.Command(target, $"SELECT 1 FROM {values} LIMIT 1");
        existingValues.Transaction = transaction;
        if (existingValues.ExecuteScalar() is not null)
            throw new InvalidOperationException("PlayerSettings migration requires an empty destination values table");
        do
        {
            using var insert = Storage.Command(target,
                $"INSERT INTO {users} (`id`, `steam`) VALUES (@id, @steam)",
                ("@id", userRows.GetInt64(0)), ("@steam", userRows.GetString(1)));
            insert.Transaction = transaction;
            insert.ExecuteNonQuery();
        }
        while (userRows.Read());
        userRows.Close();

        using var valuesCommand = Storage.Command(source, $"SELECT `user_id`, `param`, `value` FROM {values}");
        valuesCommand.Transaction = snapshot;
        using var valueRows = valuesCommand.ExecuteReader();
        while (valueRows.Read())
        {
            using var insert = Storage.Command(target,
                $"INSERT INTO {values} (`user_id`, `param`, `value`) VALUES (@id, @key, @value)",
                ("@id", valueRows.GetValue(0)), ("@key", valueRows.GetString(1)), ("@value", valueRows.GetString(2)));
            insert.Transaction = transaction;
            insert.ExecuteNonQuery();
        }

        transaction.Commit();
    }
}
