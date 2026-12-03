// =====================================================================
// Assets/Scripts/PhoneControllerServer.cs
// Single-port server on a raw TcpListener (bypasses Mono's flaky
// AcceptWebSocketAsync):
//   - serves Assets/StreamingAssets/Web/index.html at /
//   - RFC 6455 WebSocket at /ws  (works on localhost, LAN, and ngrok)
// Attach to a GameObject. Ngrok:  ngrok http 8081
// =====================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using UnityEngine;

public class PhoneControllerServer : MonoBehaviour
{
    public static event Action<string> MessageReceived; // fires on main thread

    [SerializeField]
    int Port = 8081;
    const string WsMagic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"; // RFC 6455 GUID

    TcpListener listener;
    Thread acceptThread;
    volatile bool running;

    // WebSocket clients: wrapped socket -> managed over plain TCP
    readonly ConcurrentDictionary<TcpClient, NetworkStream> wsClients =
        new ConcurrentDictionary<TcpClient, NetworkStream>();

    readonly ConcurrentQueue<string> incoming = new ConcurrentQueue<string>();

    void Start()
    {
        listener = new TcpListener(IPAddress.Any, Port);
        listener.Start();
        running = true;
        acceptThread = new Thread(AcceptLoop) { IsBackground = true };
        acceptThread.Start();
        Debug.Log($"Server running at http://localhost:{Port}/  (websocket at /ws)");
    }

    void Update()
    {
        while (incoming.TryDequeue(out var msg))
        {
            Debug.Log($"Button pressed! Message from page: {msg}");
            MessageReceived?.Invoke(msg);
        }
    }

    // ---------------------------------------------------------------
    // Accept loop: each connection handled on its own thread
    // ---------------------------------------------------------------
    void AcceptLoop()
    {
        while (running)
        {
            TcpClient client;
            try { client = listener.AcceptTcpClient(); }
            catch { break; }

            var t = new Thread(() => HandleConnection(client)) { IsBackground = true };
            t.Start();
        }
    }

    void HandleConnection(TcpClient client)
    {
        var stream = client.GetStream();
        stream.ReadTimeout = 5000;

        // --- Read request head -------------------------------------
        string head;
        try { head = ReadHttpHead(stream); }
        catch { client.Close(); return; }
        if (head == null) { client.Close(); return; }

        var (method, path, headers) = ParseHead(head);
        stream.ReadTimeout = Timeout.Infinite;

        // --- WebSocket upgrade --------------------------------------
        if (path == "/ws" && headers.TryGetValue("upgrade", out var upg) &&
            upg.ToLower().Contains("websocket"))
        {
            DoWebSocket(client, stream, headers);
            return;
        }

        // --- Static files -------------------------------------------
        if (path == "/") path = "/index.html";

        string file = Path.Combine(Application.streamingAssetsPath,
                                   "Web" + path.Replace('/', Path.DirectorySeparatorChar));

        byte[] body;
        int status;
        string ctype;
        if (File.Exists(file))
        {
            body = File.ReadAllBytes(file);
            status = 200;
            ctype = MimeFor(Path.GetExtension(file));
        }
        else
        {
            body = Encoding.UTF8.GetBytes("<h1>404 Not Found</h1>");
            status = 404;
            ctype = "text/html";
        }

        var resp = Encoding.UTF8.GetBytes(
            $"HTTP/1.1 {status} {StatusText(status)}\r\n" +
            $"Content-Type: {ctype}\r\n" +
            $"Content-Length: {body.Length}\r\n" +
            "Access-Control-Allow-Origin: *\r\n" +
            "Connection: close\r\n\r\n");
        stream.Write(resp, 0, resp.Length);
        stream.Write(body, 0, body.Length);
        stream.Flush();
        client.Close();
    }

    // ---------------------------------------------------------------
    // WebSocket: handshake + message loop (RFC 6455)
    // ---------------------------------------------------------------
    void DoWebSocket(TcpClient client, NetworkStream stream, Dictionary<string, string> headers)
    {
        if (!headers.TryGetValue("sec-websocket-key", out var key)) { client.Close(); return; }

        string accept = Convert.ToBase64String(
            SHA1.Create().ComputeHash(Encoding.ASCII.GetBytes(key + WsMagic)));

        byte[] respBytes = Encoding.UTF8.GetBytes(
            "HTTP/1.1 101 Switching Protocols\r\n" +
            "Upgrade: websocket\r\n" +
            "Connection: Upgrade\r\n" +
            $"Sec-WebSocket-Accept: {accept}\r\n\r\n");
        stream.Write(respBytes, 0, respBytes.Length);
        stream.Flush();

        wsClients[client] = stream;
        Debug.Log("Page connected via websocket.");

        try
        {
            while (running && client.Connected)
            {
                if (!stream.DataAvailable)
                {
                    Thread.Sleep(20);
                    continue;
                }

                int opcode = stream.ReadByte();
                bool masked = (stream.ReadByte() & 0x80) != 0;

                ulong len = (ulong)stream.ReadByte() & 0x7F;
                if (len == 126) len = (ulong)((stream.ReadByte() << 8) | stream.ReadByte());
                else if (len == 127)
                {
                    len = 0;
                    for (int i = 0; i < 8; i++) len = (len << 8) | (ulong)(stream.ReadByte() & 0xFF);
                }

                byte[] mask = new byte[4];
                if (masked) ReadExactly(stream, mask, 0, 4); // FIXED: use local helper, not stream extension

                var payload = new byte[len];
                ReadExactly(stream, payload, 0, (int)len);
                if (masked)
                    for (int i = 0; i < payload.Length; i++)
                        payload[i] ^= mask[i % 4];

                switch (opcode)
                {
                    case 0x1: // text
                        incoming.Enqueue(Encoding.UTF8.GetString(payload));
                        break;
                    case 0x8: // close
                        SendFrame(stream, 0x8, payload);
                        client.Close();
                        return;
                    case 0x9: // ping -> pong
                        SendFrame(stream, 0xA, payload);
                        break;
                }
            }
        }
        catch { /* connection dropped */ }

        wsClients.TryRemove(client, out _);
        Debug.Log("Page disconnected.");
        client.Close();
    }

    // ---------------------------------------------------------------
    // Send a text message to all connected pages (call from Unity)
    // ---------------------------------------------------------------
    public static void Broadcast(string message)
    {
        byte[] payload = Encoding.UTF8.GetBytes(message);
        foreach (var kv in Instance.wsClients)
        {
            try { SendFrame(kv.Value, 0x1, payload); } catch { }
        }
    }

    static PhoneControllerServer Instance;

    void Awake() => Instance = this;

    static void SendFrame(NetworkStream stream, int opcode, byte[] payload)
    {
        var buf = new MemoryStream();
        buf.WriteByte((byte)(0x80 | opcode)); // FIN + opcode

        if (payload.Length < 126) buf.WriteByte((byte)payload.Length);
        else if (payload.Length <= ushort.MaxValue)
        {
            buf.WriteByte(126);
            buf.WriteByte((byte)(payload.Length >> 8));
            buf.WriteByte((byte)payload.Length);
        }
        else
        {
            buf.WriteByte(127);
            for (int i = 7; i >= 0; i--)
                buf.WriteByte((byte)(payload.Length >> (8 * i)));
        }
        buf.Write(payload, 0, payload.Length);

        var bytes = buf.ToArray();
        stream.Write(bytes, 0, bytes.Length);
        stream.Flush();
    }

    // ---------------------------------------------------------------
    // Minimal HTTP helpers
    // ---------------------------------------------------------------
    string ReadHttpHead(NetworkStream stream)
    {
        var sb = new StringBuilder();
        var buf = new byte[1];
        while (sb.Length < 16 * 1024)
        {
            if (stream.Read(buf, 0, 1) == 0) return null;
            sb.Append((char)buf[0]);
            if (sb.Length >= 4 && sb.ToString(sb.Length - 4, 4) == "\r\n\r\n")
                return sb.ToString();
        }
        return null;
    }

    static (string method, string path, Dictionary<string, string> headers) ParseHead(string head)
    {
        var lines = head.Split(new[] { "\r\n" }, StringSplitOptions.RemoveEmptyEntries);
        var first = lines[0].Split(' ');
        var headers = new Dictionary<string, string>();
        for (int i = 1; i < lines.Length; i++)
        {
            int c = lines[i].IndexOf(':');
            if (c > 0)
                headers[lines[i].Substring(0, c).Trim().ToLower()] = lines[i].Substring(c + 1).Trim();
        }
        return (first[0], first.Length > 1 ? first[1] : "/", headers);
    }

    static void ReadExactly(NetworkStream stream, byte[] buffer, int offset, int count)
    {
        int total = 0;
        while (total < count)
        {
            int n = stream.Read(buffer, offset + total, count - total);
            if (n <= 0) throw new IOException("connection closed");
            total += n;
        }
    }

    string MimeFor(string ext) => ext switch
    {
        ".html" => "text/html",
        ".js" => "application/javascript",
        ".css" => "text/css",
        ".png" => "image/png",
        ".jpg" => "image/jpeg",
        _ => "application/octet-stream"
    };

    string StatusText(int s) => s == 200 ? "OK" : s == 404 ? "Not Found" : "Error";

    void OnDestroy()
    {
        running = false;
        foreach (var kv in wsClients)
        {
            try { kv.Key.Close(); } catch { }
        }
        wsClients.Clear();
        try { listener?.Stop(); } catch { }
    }
}
