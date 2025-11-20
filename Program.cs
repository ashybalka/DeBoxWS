using System.Net.WebSockets;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://0.0.0.0:5066");
var app = builder.Build();

app.Use(async (context, next) =>
{
    if (string.Equals(context.Request.Path.Value, "/", StringComparison.Ordinal))
    {
        context.Response.Redirect("/index.html", permanent: true);
        return;
    }
    await next();
});

app.UseDefaultFiles();
app.UseStaticFiles();
app.UseWebSockets();

app.MapGet("/health", () => "OK");

var connections = new ConcurrentDictionary<Guid, (WebSocket Socket, string Role)>();

// Хранилище записей
var records = new ConcurrentDictionary<int, (string Value1, string Value2)>();
int recordCounter = 1;

app.Map("/ws", async context =>
{
    if (context.WebSockets.IsWebSocketRequest)
    {
        using var webSocket = await context.WebSockets.AcceptWebSocketAsync();
        var role = context.Request.Query["client"].ToString();
        if (string.IsNullOrWhiteSpace(role)) role = "unknown";
        var id = Guid.NewGuid();
        connections[id] = (webSocket, role);

        Console.WriteLine($"[Connected] Role: {role}, Id: {id}");
        PrintConnectedDevices(connections);

        // Отправляем snapshot новому клиенту
        if (role == "browser")
        {
            await SendSnapshotToClient(webSocket);
            await SendRecordsToClient(webSocket);
        }

        // Уведомляем всех браузеров о новом подключении
        await BroadcastJoin(id.ToString(), role);

        try
        {
            var buffer = new byte[1024 * 4]; // Увеличил размер буфера
            while (webSocket.State == WebSocketState.Open)
            {
                var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None);
                    break;
                }
                else if (result.MessageType == WebSocketMessageType.Text)
                {
                    var json = Encoding.UTF8.GetString(buffer, 0, result.Count);
                    await ProcessMessage(id, json, records, ref recordCounter); // Вызываем обработку сообщения
                }
            }
        }
        finally
        {
            connections.TryRemove(id, out _);
            Console.WriteLine($"[Disconnected] Role: {role}, Id: {id}");
            PrintConnectedDevices(connections);

            // Уведомляем всех браузеров об отключении
            await BroadcastLeave(id.ToString(), role);
        }
    }
    else
    {
        context.Response.StatusCode = 400;
    }
});

// Эндпоинт для получения всех записей
app.MapGet("/api/records", () =>
{
    var result = records.Select(r => new {
        id = r.Key,
        value1 = r.Value.Value1,
        value2 = r.Value.Value2
    }).ToList();
    return result;
});

// Эндпоинт для добавления записи
app.MapPost("/api/records", async (HttpContext context) =>
{
    using var reader = new StreamReader(context.Request.Body);
    var json = await reader.ReadToEndAsync();
    try
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var value1 = root.GetProperty("value1").GetString();
        var value2 = root.GetProperty("value2").GetString();

        var newId = Interlocked.Increment(ref recordCounter);
        records[newId] = (value1, value2);

        var message = new
        {
            type = "record_update",
            action = "add",
            record = new { id = newId, value1 = value1, value2 = value2 }
        };

        await BroadcastToBrowsers(message);

        return Results.Ok(new { id = newId });
    }
    catch (Exception ex)
    {
        return Results.BadRequest(new { error = ex.Message });
    }
});

app.MapDelete("/api/records/{id:int}", (int id) =>
{
    if (records.TryRemove(id, out _))
    {
        var message = new
        {
            type = "record_update",
            action = "delete",
            recordId = id
        };

        BroadcastToBrowsers(message);

        return Results.Ok();
    }
    return Results.NotFound();
});

app.Run();

static void PrintConnectedDevices(ConcurrentDictionary<Guid, (WebSocket Socket, string Role)> connections)
{
    Console.WriteLine("----- Connected Devices -----");
    foreach (var kvp in connections)
    {
        Console.WriteLine($"Id: {kvp.Key} Role: {kvp.Value.Role} State: {kvp.Value.Socket.State}");
    }
    Console.WriteLine("-----------------------------");
}

async Task SendSnapshotToClient(WebSocket socket)
{
    var espIds = connections
        .Where(c => c.Value.Role == "esp32" && c.Value.Socket.State == WebSocketState.Open)
        .Select(c => c.Key.ToString())
        .ToList();

    var message = new
    {
        type = "presence",
        action = "snapshot",
        ids = espIds
    };

    var json = JsonSerializer.Serialize(message);
    var bytes = Encoding.UTF8.GetBytes(json);

    if (socket.State == WebSocketState.Open)
    {
        await socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, CancellationToken.None);
    }
}

async Task BroadcastJoin(string id, string role)
{
    if (role != "esp32") return;

    var message = new
    {
        type = "presence",
        action = "join",
        id = id
    };

    await BroadcastToBrowsers(message);
}

async Task BroadcastLeave(string id, string role)
{
    if (role != "esp32") return;

    var message = new
    {
        type = "presence",
        action = "leave",
        id = id
    };

    await BroadcastToBrowsers(message);
}

async Task BroadcastToBrowsers(object message)
{
    var json = JsonSerializer.Serialize(message);
    var bytes = Encoding.UTF8.GetBytes(json);

    var browsers = connections
        .Where(c => c.Value.Role == "browser" && c.Value.Socket.State == WebSocketState.Open)
        .Select(c => c.Value.Socket)
        .ToList();

    foreach (var socket in browsers)
    {
        try
        {
            await socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, CancellationToken.None);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error sending to browser: {ex.Message}");
        }
    }
}

async Task SendRecordsToClient(WebSocket socket)
{
    var message = new
    {
        type = "records_snapshot",
        records = records.Select(r => new { id = r.Key, value1 = r.Value.Value1, value2 = r.Value.Value2 }).ToList()
    };

    var json = JsonSerializer.Serialize(message);
    var bytes = Encoding.UTF8.GetBytes(json);

    if (socket.State == WebSocketState.Open)
    {
        await socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, CancellationToken.None);
    }
}

static async Task ProcessMessage(Guid senderId, string json, ConcurrentDictionary<int, (string Value1, string Value2)> recordsRef, ref int counterRef)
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
                var value1 = root.GetProperty("value1").GetString();
                var value2 = root.GetProperty("value2").GetString();

                var newId = Interlocked.Increment(ref counterRef);
                recordsRef[newId] = (value1, value2);

                var message = new
                {
                    type = "record_update",
                    action = "add",
                    record = new { id = newId, value1 = value1, value2 = value2 }
                };

                await BroadcastToBrowsers(message);
            }
            else if (action == "delete")
            {
                var recordId = root.GetProperty("recordId").GetInt32();

                if (recordsRef.TryRemove(recordId, out _))
                {
                    var message = new
                    {
                        type = "record_update",
                        action = "delete",
                        recordId = recordId
                    };

                    await BroadcastToBrowsers(message);
                }
            }
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error processing message: {ex.Message}");
    }
}