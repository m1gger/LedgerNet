using System.Text.Json;
using System.Text.Json.Serialization;

namespace LedgerNet.Common;

// One shared System.Text.Json configuration for every byte that crosses a
// socket or is appended to the write-ahead log. Each message/command hierarchy
// declares its own polymorphism via [JsonPolymorphic] / [JsonDerivedType].
public static class Serialization
{
    public static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
        Converters = { new JsonStringEnumConverter() },
    };
}
