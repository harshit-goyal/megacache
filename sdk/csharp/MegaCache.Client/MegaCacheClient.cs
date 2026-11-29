// MegaCache C# SDK 1.0. One file, no dependencies beyond the .NET base library.
using System.Globalization;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;

namespace MegaCache;

/// <summary>Base class of every error the client raises.</summary>
public class MegaCacheException : Exception
{
    public MegaCacheException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>The server could not be reached, or the connection failed or timed out.</summary>
public sealed class ConnectionException : MegaCacheException
{
    public ConnectionException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>The server sent a reply this client does not understand.</summary>
public sealed class ProtocolException : MegaCacheException
{
    public ProtocolException(string message) : base(message) { }
}

/// <summary>The server rejected a command.</summary>
public sealed class CommandException : MegaCacheException
{
    /// <summary>First word of the server's message: ERR, NOAUTH, WRONGPASS, BUSY, ...</summary>
    public string Code { get; }

    public CommandException(string message) : base(message)
    {
        Code = message.Split(' ', 2)[0];
    }
}

public sealed class MegaCacheOptions
{
    public string Host { get; set; } = "127.0.0.1";
    public int Port { get; set; } = 6380;
    public string? Username { get; set; }
    public string? Password { get; set; }
    /// <summary>Limit for connecting and for each read and write.</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(5);
    /// <summary>Connect with TLS 1.2 or newer and verify the certificate and host name.</summary>
    public bool Tls { get; set; }
    /// <summary>Name the certificate must match. Defaults to <see cref="Host"/>.</summary>
    public string? TlsServerName { get; set; }
    /// <summary>PEM file of extra certificate authorities to trust, for a private CA.</summary>
    public string? TlsCaFile { get; set; }
}

/// <summary>How long a stored value is fresh and stale, and which tags remove it.</summary>
public sealed class CachePolicy
{
    public TimeSpan Ttl { get; set; } = TimeSpan.FromSeconds(60);
    public TimeSpan Stale { get; set; } = TimeSpan.FromSeconds(300);
    public IReadOnlyList<string> Tags { get; set; } = Array.Empty<string>();
    /// <summary>In GetOrLoad, return the stale value when the loader fails.</summary>
    public bool StaleIfError { get; set; }
}

/// <summary>Answer to MC.LEASE. State is fresh, stale, stale_lease, lease, or loading.</summary>
public sealed class LeaseResult
{
    public string State { get; init; } = "";
    public byte[]? Value { get; init; }
    public string? LeaseToken { get; init; }
    public TimeSpan RetryAfter { get; init; }
    /// <summary>Time left in the fresh window; null when the entry has no deadline.</summary>
    public TimeSpan? ExpiresIn { get; init; }
    /// <summary>Length of the stale window; null when the entry has no deadline.</summary>
    public TimeSpan? StaleFor { get; init; }
}

/// <summary>Answer to MC.FETCH. State is refreshed, fresh, stale, stale_if_error, or negative.</summary>
public sealed class FetchResult
{
    public string State { get; init; } = "";
    public string Origin { get; init; } = "";
    public string? Value { get; init; }
    public int? StatusCode { get; init; }
    public int Attempts { get; init; }
    public string? Error { get; init; }
}

/// <summary>Result of GetOrLoad. State is fresh, stale, loaded, or stale_if_error.</summary>
public sealed class CachedValue
{
    public byte[] Value { get; }
    public string State { get; }

    public CachedValue(byte[] value, string state)
    {
        Value = value;
        State = state;
    }

    public string Text => Encoding.UTF8.GetString(Value);
}

/// <summary>
/// A MegaCache client over one RESP2 connection. It connects on first use and
/// reconnects after a failure. One instance may be shared between threads;
/// commands are sent one at a time.
/// </summary>
public sealed class MegaCacheClient : IDisposable
{
    public const string Version = "1.0.0";

    private const int MaxBulkBytes = 16 * 1024 * 1024;
    private const int MaxArrayItems = 100_000;
    private const int MaxLineBytes = 65_536;
    private const int MaxDepth = 128;

    private readonly MegaCacheOptions _options;
    private readonly object _gate = new();
    private readonly Dictionary<string, Flight> _flights = new();
    private readonly byte[] _buffer = new byte[8192];
    private TcpClient? _socket;
    private Stream? _stream;
    private int _start;
    private int _end;

    public MegaCacheClient(MegaCacheOptions? options = null)
    {
        _options = options ?? new MegaCacheOptions();
        if (_options.Timeout <= TimeSpan.Zero) throw new ArgumentException("Timeout must be positive");
    }

    public MegaCacheClient(string host, int port) : this(new MegaCacheOptions { Host = host, Port = port }) { }

    public void Dispose()
    {
        lock (_gate) Disconnect();
    }

    // ------------------------------------------------------ Redis-style

    public string Ping() => ExpectText(Command("PING"), "PING");

    /// <summary>Returns null when the key is missing.</summary>
    public byte[]? Get(string key) => ExpectBulk(Command("GET", key), "GET");

    public string? GetString(string key)
    {
        byte[]? value = Get(key);
        return value == null ? null : Encoding.UTF8.GetString(value);
    }

    /// <summary>Stores a value with no stale window. A null expiry means no deadline.</summary>
    public void Set(string key, byte[] value, TimeSpan? expiry = null)
    {
        object[] parts = expiry is { } limit
            ? new object[] { "SET", key, value, "EX", WholeSeconds(limit, "expiry") }
            : new object[] { "SET", key, value };
        ExpectOk(Command(parts), "SET");
    }

    public void Set(string key, string value, TimeSpan? expiry = null) =>
        Set(key, Encoding.UTF8.GetBytes(value), expiry);

    /// <summary>Returns one entry per key, in request order; null for a missing key.</summary>
    public byte[]?[] MGet(params string[] keys)
    {
        object?[] items = ExpectArray(Command(Parts("MGET", keys)), "MGET");
        if (items.Length != keys.Length) throw Broken("MGET must return one value per key");
        return items.Select(item => ExpectBulk(item, "MGET")).ToArray();
    }

    public void MSet(IEnumerable<KeyValuePair<string, byte[]>> values)
    {
        var parts = new List<object> { "MSET" };
        foreach (var pair in values)
        {
            parts.Add(pair.Key);
            parts.Add(pair.Value);
        }
        ExpectOk(Command(parts.ToArray()), "MSET");
    }

    /// <summary>Returns how many of the keys existed.</summary>
    public long Delete(params string[] keys) => ExpectInteger(Command(Parts("DEL", keys)), "DEL");

    public long Exists(params string[] keys) => ExpectInteger(Command(Parts("EXISTS", keys)), "EXISTS");

    /// <summary>Returns false when the key is missing.</summary>
    public bool Expire(string key, int seconds) => ExpectInteger(Command("EXPIRE", key, seconds), "EXPIRE") == 1;

    /// <summary>Seconds left, -1 for a key with no deadline, -2 for a missing key.</summary>
    public long Ttl(string key) => ExpectInteger(Command("TTL", key), "TTL");

    // -------------------------------------------------------- MegaCache

    /// <summary>
    /// Stores a value with fresh and stale windows and tags. Pass the token
    /// from a lease to complete that lease.
    /// </summary>
    public void Put(string key, byte[] value, CachePolicy? policy = null, string? leaseToken = null)
    {
        policy ??= new CachePolicy();
        if (policy.Ttl < TimeSpan.FromSeconds(1)) throw new ArgumentException("Ttl must be at least one second");
        var parts = new List<object>
        {
            "MC.SET", key, value, "TTL", WholeSeconds(policy.Ttl, "Ttl"), "STALE", WholeSeconds(policy.Stale, "Stale"),
        };
        if (policy.Tags.Count > 0)
        {
            parts.Add("TAGS");
            parts.Add(policy.Tags.Count);
            parts.AddRange(policy.Tags);
        }
        if (!string.IsNullOrEmpty(leaseToken))
        {
            parts.Add("LEASE");
            parts.Add(leaseToken);
        }
        ExpectOk(Command(parts.ToArray()), "MC.SET");
    }

    public void Put(string key, string value, CachePolicy? policy = null, string? leaseToken = null) =>
        Put(key, Encoding.UTF8.GetBytes(value), policy, leaseToken);

    /// <summary>Reads a key and, on a miss or a stale value, asks for the right to refresh it.</summary>
    public LeaseResult Lease(string key)
    {
        object?[] items = ExpectArray(Command("MC.LEASE", key, "WINDOWS"), "MC.LEASE");
        if (items.Length == 0) throw Broken("MC.LEASE returned an empty reply");
        string state = ExpectText(items[0], "MC.LEASE state");
        switch (state)
        {
            case "fresh" when items.Length is 2 or 4:
                return new LeaseResult
                {
                    State = state,
                    Value = RequiredBulk(items[1], "MC.LEASE value"),
                    ExpiresIn = items.Length > 2 ? Window(items[2]) : null,
                    StaleFor = items.Length > 3 ? Window(items[3]) : null,
                };
            case "stale" when items.Length is 2 or 3:
                return new LeaseResult
                {
                    State = state,
                    Value = RequiredBulk(items[1], "MC.LEASE value"),
                    StaleFor = items.Length > 2 ? Window(items[2]) : null,
                };
            case "stale_lease" when items.Length is 3 or 4:
                return new LeaseResult
                {
                    State = state,
                    Value = RequiredBulk(items[1], "MC.LEASE value"),
                    LeaseToken = ExpectText(items[2], "MC.LEASE token"),
                    StaleFor = items.Length > 3 ? Window(items[3]) : null,
                };
            case "lease" when items.Length == 2:
                return new LeaseResult { State = state, LeaseToken = ExpectText(items[1], "MC.LEASE token") };
            case "loading" when items.Length == 2:
                long retry = ExpectInteger(items[1], "MC.LEASE retry");
                if (retry < 0) throw Broken("MC.LEASE retry interval is negative");
                return new LeaseResult { State = state, RetryAfter = TimeSpan.FromMilliseconds(retry) };
            default:
                throw Broken("unexpected MC.LEASE reply");
        }
    }

    /// <summary>Removes every entry carrying any of the tags and returns the count.</summary>
    public long Invalidate(params string[] tags) => ExpectInteger(Command(Parts("MC.INVALIDATE", tags)), "MC.INVALIDATE");

    /// <summary>Reads a key through an HTTP origin configured on the server.</summary>
    public FetchResult Fetch(string key, string origin, string path, bool refresh = false, string? traceparent = null)
    {
        var parts = new List<object> { "MC.FETCH", key, origin, path };
        if (refresh) parts.Add("REFRESH");
        if (!string.IsNullOrEmpty(traceparent))
        {
            parts.Add("TRACEPARENT");
            parts.Add(traceparent);
        }
        JsonElement document = ParseObject(Command(parts.ToArray()), "MC.FETCH");
        try
        {
            return new FetchResult
            {
                State = document.GetProperty("state").GetString() ?? throw new FormatException(),
                Origin = document.GetProperty("origin").GetString() ?? throw new FormatException(),
                Value = Field(document, "value") is { } value
                    ? (value.ValueKind == JsonValueKind.String ? value.GetString() : value.GetRawText())
                    : null,
                StatusCode = Field(document, "status_code")?.GetInt32(),
                Attempts = Field(document, "attempts")?.GetInt32() ?? 0,
                Error = Field(document, "error")?.GetString(),
            };
        }
        catch (Exception error) when (error is KeyNotFoundException or InvalidOperationException or FormatException)
        {
            throw Broken("MC.FETCH returned JSON with unexpected fields");
        }
    }

    /// <summary>Cluster status as a JSON object.</summary>
    public JsonElement Status()
    {
        JsonElement document = ParseObject(Command("MC.STATUS"), "MC.STATUS");
        if (Field(document, "degraded")?.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
        {
            throw Broken("MC.STATUS must report a boolean degraded field");
        }
        return document;
    }

    /// <summary>
    /// Returns the cached value, or runs the loader and stores its result.
    /// Callers sharing this client run one loader per key, and the server's
    /// refresh lease extends that to other clients and processes. A loader
    /// that throws stores nothing and its exception reaches every waiting caller.
    /// </summary>
    public CachedValue GetOrLoad(string key, Func<byte[]> loader, CachePolicy? policy = null)
    {
        policy ??= new CachePolicy();
        Flight flight;
        bool leader;
        lock (_flights)
        {
            leader = !_flights.TryGetValue(key, out Flight? existing);
            flight = existing ?? new Flight();
            if (leader) _flights[key] = flight;
        }
        if (!leader)
        {
            flight.Done.Wait();
            if (flight.Error != null) ExceptionDispatchInfo.Capture(flight.Error).Throw();
            return flight.Value!;
        }
        try
        {
            flight.Value = Load(key, loader, policy);
            return flight.Value;
        }
        catch (Exception error)
        {
            flight.Error = error;
            throw;
        }
        finally
        {
            lock (_flights) _flights.Remove(key);
            flight.Done.Set();
        }
    }

    private CachedValue Load(string key, Func<byte[]> loader, CachePolicy policy)
    {
        while (true)
        {
            LeaseResult lease = Lease(key);
            switch (lease.State)
            {
                case "fresh":
                case "stale":
                    return new CachedValue(lease.Value!, lease.State);
                case "loading":
                    Thread.Sleep(lease.RetryAfter > TimeSpan.FromMilliseconds(1) ? lease.RetryAfter : TimeSpan.FromMilliseconds(1));
                    continue;
            }
            byte[] value;
            try
            {
                value = loader() ?? throw new InvalidOperationException("the loader returned null");
                Put(key, value, policy, lease.LeaseToken);
            }
            catch when (policy.StaleIfError && lease.Value != null)
            {
                return new CachedValue(lease.Value, "stale_if_error");
            }
            return new CachedValue(value, "loaded");
        }
    }

    // ---------------------------------------------------------- command

    /// <summary>
    /// Sends any command. Parts may be string, byte[], int, or long. The reply
    /// is a string (status), long, byte[] (bulk), object?[] (array), or null.
    /// </summary>
    public object? Command(params object[] parts)
    {
        if (parts.Length == 0) throw new ArgumentException("a command needs at least one part");
        byte[] request = Encode(parts);
        lock (_gate)
        {
            Connect();
            return Exchange(request);
        }
    }

    private object? Exchange(byte[] request)
    {
        try
        {
            _stream!.Write(request, 0, request.Length);
            _stream.Flush();
            return ReadReply(0);
        }
        catch (CommandException)
        {
            throw; // the reply was read completely, so the connection is still in step
        }
        catch (ProtocolException)
        {
            Disconnect();
            throw;
        }
        catch (Exception error) when (error is IOException or SocketException or ObjectDisposedException)
        {
            Disconnect();
            throw new ConnectionException("MegaCache connection failed: " + error.Message, error);
        }
    }

    private static byte[] Encode(object[] parts)
    {
        using var buffer = new MemoryStream();
        void Line(string text)
        {
            byte[] bytes = Encoding.ASCII.GetBytes(text + "\r\n");
            buffer.Write(bytes, 0, bytes.Length);
        }
        Line("*" + parts.Length.ToString(CultureInfo.InvariantCulture));
        foreach (object part in parts)
        {
            byte[] bytes = part switch
            {
                byte[] raw => raw,
                string text => Encoding.UTF8.GetBytes(text),
                int number => Encoding.ASCII.GetBytes(number.ToString(CultureInfo.InvariantCulture)),
                long number => Encoding.ASCII.GetBytes(number.ToString(CultureInfo.InvariantCulture)),
                _ => throw new ArgumentException("unsupported command part of type " + (part?.GetType().Name ?? "null")),
            };
            Line("$" + bytes.Length.ToString(CultureInfo.InvariantCulture));
            buffer.Write(bytes, 0, bytes.Length);
            Line("");
        }
        return buffer.ToArray();
    }

    // ------------------------------------------------------- connection

    private void Connect()
    {
        if (_stream != null) return;
        var socket = new TcpClient { NoDelay = true };
        try
        {
            if (!socket.ConnectAsync(_options.Host, _options.Port).Wait(_options.Timeout))
            {
                throw new SocketException((int)SocketError.TimedOut);
            }
            socket.SendTimeout = socket.ReceiveTimeout = (int)Math.Min(_options.Timeout.TotalMilliseconds, int.MaxValue);
            Stream stream = socket.GetStream();
            if (_options.Tls) stream = Secure(stream);
            _socket = socket;
            _stream = stream;
            _start = _end = 0;
        }
        catch (Exception error) when (error is not MegaCacheException)
        {
            socket.Dispose();
            Exception cause = error is AggregateException { InnerException: { } inner } ? inner : error;
            throw new ConnectionException(
                $"cannot connect to MegaCache at {_options.Host}:{_options.Port}: {cause.Message}", cause);
        }
        if (string.IsNullOrEmpty(_options.Password)) return;
        try
        {
            object[] login = string.IsNullOrEmpty(_options.Username)
                ? new object[] { "AUTH", _options.Password }
                : new object[] { "AUTH", _options.Username, _options.Password };
            if (Exchange(Encode(login)) as string != "OK") throw new ProtocolException("AUTH must answer OK");
        }
        catch
        {
            Disconnect();
            throw;
        }
    }

    private SslStream Secure(Stream stream)
    {
        X509Certificate2Collection? authorities = null;
        if (_options.TlsCaFile != null)
        {
            authorities = new X509Certificate2Collection();
            authorities.ImportFromPemFile(_options.TlsCaFile);
            if (authorities.Count == 0) throw new ConnectionException("the CA file contains no certificates");
        }
        var secured = new SslStream(stream, false);
        var settings = new SslClientAuthenticationOptions
        {
            TargetHost = _options.TlsServerName ?? _options.Host,
            EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
        };
        if (authorities != null)
        {
            // Trust the system authorities and the ones in the file; the host
            // name must still match.
            settings.RemoteCertificateValidationCallback = (_, certificate, _, errors) =>
            {
                if (errors == SslPolicyErrors.None) return true;
                if (certificate == null || (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0) return false;
                using var chain = new X509Chain();
                chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                chain.ChainPolicy.CustomTrustStore.AddRange(authorities);
                chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                return chain.Build(new X509Certificate2(certificate));
            };
        }
        try
        {
            secured.AuthenticateAsClient(settings);
        }
        catch (AuthenticationException error)
        {
            secured.Dispose();
            throw new ConnectionException("TLS verification failed: " + error.Message, error);
        }
        return secured;
    }

    private void Disconnect()
    {
        _stream?.Dispose();
        _socket?.Dispose();
        _stream = null;
        _socket = null;
        _start = _end = 0;
    }

    // ------------------------------------------------------ RESP reader

    private object? ReadReply(int depth)
    {
        if (depth > MaxDepth) throw new ProtocolException("reply is nested too deeply");
        string line = ReadLine();
        if (line.Length == 0) throw new ProtocolException("empty reply line");
        string rest = line.Substring(1);
        switch (line[0])
        {
            case '+':
                return rest;
            case '-':
                throw new CommandException(rest);
            case ':':
                return Number(rest);
            case '$':
                long length = Number(rest);
                if (length == -1) return null;
                if (length < 0 || length > MaxBulkBytes) throw new ProtocolException("bulk reply length is out of range");
                byte[] value = new byte[length];
                ReadExact(value);
                if (ReadByte() != '\r' || ReadByte() != '\n') throw new ProtocolException("bulk reply is not terminated");
                return value;
            case '*':
                long count = Number(rest);
                if (count == -1) return null;
                if (count < 0 || count > MaxArrayItems) throw new ProtocolException("array reply length is out of range");
                var items = new object?[count];
                for (int index = 0; index < count; index++) items[index] = ReadReply(depth + 1);
                return items;
            default:
                throw new ProtocolException("unknown reply type");
        }
    }

    private static long Number(string text)
    {
        if (!long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value))
        {
            throw new ProtocolException("reply contains an invalid integer");
        }
        return value;
    }

    private string ReadLine()
    {
        var line = new MemoryStream();
        while (true)
        {
            int next = ReadByte();
            if (next == '\r')
            {
                if (ReadByte() != '\n') throw new ProtocolException("reply line is not terminated");
                return Encoding.UTF8.GetString(line.GetBuffer(), 0, (int)line.Length);
            }
            if (line.Length >= MaxLineBytes) throw new ProtocolException("reply line is too long");
            line.WriteByte((byte)next);
        }
    }

    private int ReadByte()
    {
        if (_start == _end) Fill();
        return _buffer[_start++];
    }

    private void ReadExact(byte[] target)
    {
        int written = 0;
        while (written < target.Length)
        {
            if (_start == _end) Fill();
            int count = Math.Min(_end - _start, target.Length - written);
            Buffer.BlockCopy(_buffer, _start, target, written, count);
            _start += count;
            written += count;
        }
    }

    private void Fill()
    {
        int count = _stream!.Read(_buffer, 0, _buffer.Length);
        if (count <= 0) throw new IOException("the server closed the connection");
        _start = 0;
        _end = count;
    }

    // ---------------------------------------------------- reply checks

    /// <summary>A reply of the wrong shape leaves nothing to trust, so the connection is dropped.</summary>
    private ProtocolException Broken(string message)
    {
        lock (_gate) Disconnect();
        return new ProtocolException(message);
    }

    private void ExpectOk(object? reply, string command)
    {
        if (reply as string != "OK") throw Broken(command + " must answer OK");
    }

    private string ExpectText(object? reply, string what) => reply switch
    {
        string text => text,
        byte[] bytes => Encoding.UTF8.GetString(bytes),
        _ => throw Broken(what + " must be text"),
    };

    private byte[]? ExpectBulk(object? reply, string what) => reply switch
    {
        null => null,
        byte[] bytes => bytes,
        _ => throw Broken(what + " must be a bulk string or null"),
    };

    private byte[] RequiredBulk(object? reply, string what) =>
        reply as byte[] ?? throw Broken(what + " must be a bulk string");

    private long ExpectInteger(object? reply, string what) =>
        reply is long number ? number : throw Broken(what + " must be an integer");

    private object?[] ExpectArray(object? reply, string what) =>
        reply as object?[] ?? throw Broken(what + " must be an array");

    /// <summary>A window in milliseconds; -1 means the entry has no deadline.</summary>
    private TimeSpan? Window(object? reply)
    {
        long milliseconds = ExpectInteger(reply, "MC.LEASE window");
        if (milliseconds < -1) throw Broken("MC.LEASE window is out of range");
        return milliseconds == -1 ? null : TimeSpan.FromMilliseconds(milliseconds);
    }

    private JsonElement ParseObject(object? reply, string command)
    {
        byte[] bytes = RequiredBulk(reply, command);
        try
        {
            using JsonDocument document = JsonDocument.Parse(bytes);
            if (document.RootElement.ValueKind != JsonValueKind.Object) throw new JsonException();
            return document.RootElement.Clone();
        }
        catch (JsonException)
        {
            throw Broken(command + " must return a JSON object");
        }
    }

    /// <summary>The named field, or null when it is absent or JSON null.</summary>
    private static JsonElement? Field(JsonElement document, string name) =>
        document.TryGetProperty(name, out JsonElement value) && value.ValueKind != JsonValueKind.Null ? value : null;

    private static object[] Parts(string command, string[] arguments)
    {
        var parts = new object[arguments.Length + 1];
        parts[0] = command;
        Array.Copy(arguments, 0, parts, 1, arguments.Length);
        return parts;
    }

    private static long WholeSeconds(TimeSpan duration, string name)
    {
        if (duration < TimeSpan.Zero) throw new ArgumentException(name + " cannot be negative");
        return (long)duration.TotalSeconds;
    }

    private sealed class Flight
    {
        public readonly ManualResetEventSlim Done = new(false);
        public CachedValue? Value;
        public Exception? Error;
    }
}
