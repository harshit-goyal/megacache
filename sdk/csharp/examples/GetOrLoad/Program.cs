// Cache-aside with the C# SDK: load a user once, then serve it from MegaCache.
//
//     dotnet run --project sdk/csharp/examples/GetOrLoad     (needs `mc serve` on 127.0.0.1:6380)
using System.Text;
using MegaCache;

// Stands in for a database query.
byte[] LoadUser(int id)
{
    Console.WriteLine($"loaded user {id} from the database");
    return Encoding.UTF8.GetBytes($"{{\"id\":{id},\"name\":\"Ada\"}}");
}

using var cache = new MegaCacheClient(); // 127.0.0.1:6380
var policy = new CachePolicy
{
    Ttl = TimeSpan.FromSeconds(60),    // fresh for one minute
    Stale = TimeSpan.FromSeconds(300), // then usable as stale for five more
    Tags = new[] { "users" },
};

try
{
    for (int round = 0; round < 2; round++)
    {
        CachedValue user = cache.GetOrLoad("user:42", () => LoadUser(42), policy);
        Console.WriteLine($"{user.Text} ({user.State})"); // loaded, then fresh
    }
    Console.WriteLine($"invalidated {cache.Invalidate("users")} entry"); // the next call loads again
}
catch (MegaCacheException error)
{
    Console.Error.WriteLine(error.Message);
    return 1;
}
return 0;
