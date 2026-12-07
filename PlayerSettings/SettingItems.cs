namespace PlayerSettings;

internal static class SettingItems
{
    internal static void Add(List<SettingItem> items, SettingItem item)
    {
        items.RemoveAll(existing => existing.Name == item.Name);
        items.Add(item);
    }
}
