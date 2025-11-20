using System.Net.WebSockets;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://0.0.0.0:5066");
var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();
app.UseWebSockets();

app.MapGet("/health", () => "OK");

// ================================
//   STATE
// ================================

var connections = new ConcurrentDictionary<Guid, (WebSocket Socket, string Role)>();

var records = new ConcurrentDictionary<int, (string Value1, string Value2)>();
int recordCounter = 1;
int recordSendIndex = 1;
// ================================
//   TIMER: каждые 10 секунд
// ================================
var timer = new PeriodicTimer(TimeSpan.FromSeconds(10));

_ = Task.Run(async () =>
{
    while (await timer.WaitForNextTickAsync())
    {
        try
        {
            await BroadcastOneRecordToEsp();
        }
        catch (Exception ex)
        {
            Console.WriteLine("[Timer error] " + ex.Message);
        }
    }
});

// ================================
//   WEBSOCKET
// ================================

app.Map("/ws", async ctx =>
{
    if (!ctx.WebSockets.IsWebSocketRequest)
    {
        ctx.Response.StatusCode = 400;
        return;
    }

    var socket = await ctx.WebSockets.AcceptWebSocketAsync();
    var id = Guid.NewGuid();
    var role = ctx.Request.Query["client"].ToString();
    if (string.IsNullOrWhiteSpace(role)) role = "unknown";

    connections[id] = (socket, role);

    Console.WriteLine($"[Connected] {id} ({role})");

    await SendPresenceSnapshot(socket);
    await SendRecordsSnapshot(socket);

    await BroadcastPresenceUpdate();

    var buffer = new byte[4096];
    var sb = new StringBuilder();

    try
    {
        while (socket.State == WebSocketState.Open)
        {
            var result = await socket.ReceiveAsync(buffer, CancellationToken.None);

            if (result.MessageType == WebSocketMessageType.Close)
                break;

            if (result.MessageType == WebSocketMessageType.Text)
            {
                sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));

                if (result.EndOfMessage)
                {
                    var msg = sb.ToString();
                    sb.Clear();

                    Console.WriteLine($"[Message] {id}: {msg}");
                    await HandleMessage(id, msg);
                }
            }
        }
    }
    finally
    {
        connections.TryRemove(id, out _);
        Console.WriteLine($"[Disconnected] {id} ({role})");

        await BroadcastPresenceUpdate();

        if (socket.State == WebSocketState.Open)
            await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None);
    }
});

// ================================
//   MESSAGE HANDLING
// ================================

async Task HandleMessage(Guid senderId, string json)
{
    try
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        var type = root.GetProperty("type").GetString();

        if (type == "record_command")
        {
            var action = root.GetProperty("action").GetString();

            if (action == "add")
            {
                var v1 = root.GetProperty("value1").GetString();
                var v2 = root.GetProperty("value2").GetString();

                var id = recordCounter++;
                records[id] = (v1, v2);

                Console.WriteLine($"[Record added] {id} {v1}/{v2}");

                await BroadcastRecordsUpdate();
            }
            else if (action == "delete")
            {
                var recId = root.GetProperty("recordId").GetInt32();

                if (records.TryRemove(recId, out _))
                {
                    Console.WriteLine($"[Record deleted] {recId}");

                    await BroadcastRecordsUpdate();
                }
            }
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[Error] {ex.Message}");
    }
}

// ================================
//   PRESENCE
// ================================

async Task SendPresenceSnapshot(WebSocket socket)
{
    var ids = connections
        .Where(c => c.Value.Role == "esp32")
        .Select(c => c.Key.ToString())
        .ToList();

    var obj = new
    {
        type = "presence_snapshot",
        ids
    };

    await Send(socket, obj);
}

async Task BroadcastPresenceUpdate()
{
    var ids = connections
       .Where(c => c.Value.Role == "esp32")
       .Select(c => c.Key.ToString())
       .ToList();

    var obj = new
    {
        type = "presence_update",
        ids
    };

    await BroadcastToBrowsers(obj);
}

// ================================
//   RECORDS
// ================================

async Task SendRecordsSnapshot(WebSocket socket)
{
    var list = records
        .Select(r => new { id = r.Key, value1 = r.Value.Value1, value2 = r.Value.Value2 })
        .OrderBy(r => r.id)
        .ToList();

    var obj = new
    {
        type = "records_snapshot",
        records = list
    };

    await Send(socket, obj);
}

async Task BroadcastRecordsUpdate()
{
    // Перенумеровка
    var ordered = records
        .OrderBy(r => r.Key)
        .Select(r => (r.Value.Value1, r.Value.Value2))
        .ToList();

    records.Clear();

    int newId = 1;
    foreach (var r in ordered)
    {
        records[newId] = (r.Value1, r.Value2);
        newId++;
    }

    // Обновляем глобальный счётчик
    recordCounter = records.Count + 1;

    // Готовим список для отправки
    var list = records
        .Select(r => new { id = r.Key, value1 = r.Value.Value1, value2 = r.Value.Value2 })
        .OrderBy(r => r.id)
        .ToList();

    var obj = new
    {
        type = "records_update",
        records = list
    };

    await BroadcastToBrowsers(obj);
}

// ================================
//   HELPERS
// ================================

async Task BroadcastToBrowsers(object message)
{
    var data = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));

    foreach (var c in connections)
    {
        if (c.Value.Role != "browser") continue;
        if (c.Value.Socket.State != WebSocketState.Open) continue;

        try
        {
            await c.Value.Socket.SendAsync(data, WebSocketMessageType.Text, true, CancellationToken.None);
        }
        catch { }
    }
}

async Task Send(WebSocket socket, object message)
{
    if (socket.State != WebSocketState.Open) return;

    var data = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
    await socket.SendAsync(data, WebSocketMessageType.Text, true, CancellationToken.None);
}

async Task BroadcastOneRecordToEsp()
{
    if (records.IsEmpty)
        return;

    // Если индекс вышел за предел — начинаем сначала
    if (recordSendIndex > records.Count)
        recordSendIndex = 1;

    // Если запись была удалена — ищем следующую существующую
    while (!records.ContainsKey(recordSendIndex))
    {
        recordSendIndex++;
        if (recordSendIndex > records.Count)
            recordSendIndex = 1;
    }

    var rec = records[recordSendIndex];

    var obj = new
    {
        type = "record_single",
        id = recordSendIndex,
        value1 = rec.Value1,
        value2 = rec.Value2.ToUpper()
    };

    var json = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(obj));

    foreach (var c in connections)
    {
        if (c.Value.Role != "esp32") continue;
        if (c.Value.Socket.State != WebSocketState.Open) continue;

        try
        {
            await c.Value.Socket.SendAsync(json, WebSocketMessageType.Text, true, CancellationToken.None);
            Console.WriteLine($"[Timer] Sent record {recordSendIndex} → ESP {c.Key}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Send error] {ex.Message}");
        }
    }

    // Переходим к следующей записи
    recordSendIndex++;
}

app.Run();
