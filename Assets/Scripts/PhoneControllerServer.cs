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
            Debug.Log($" Message: {msg}");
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

        byte[] handshake = Encoding.UTF8.GetBytes(
            "HTTP/1.1 101 Switching Protocols\r\n" +
            "Upgrade: websocket\r\n" +
            "Connection: Upgrade\r\n" +
            $"Sec-WebSocket-Accept: {accept}\r\n\r\n");
        stream.Write(handshake, 0, handshake.Length);
        stream.Flush();

        wsClients[client] = stream;
        Debug.Log("Page connected via websocket.");

        var pending = new List<byte>();          // unparsed bytes
        var rbuf = new byte[8192];

        try
        {
            while (running && client.Connected)
            {
                // Pull more data off the socket
                int n = stream.Read(rbuf, 0, rbuf.Length);
                if (n <= 0) break;               // connection closed
                for (int i = 0; i < n; i++) pending.Add(rbuf[i]);

                // Parse as many complete frames as the buffer holds
                while (TryParseFrame(pending, out int opcode, out byte[] payload))
                {
                    switch (opcode)
                    {
                        case 0x1:                // text
                            string msg = Encoding.UTF8.GetString(payload);
//                            Debug.Log($"WS text ({payload.Length} bytes): {msg}");
                            incoming.Enqueue(msg);
                            break;
                        case 0x8:                // close
                            SendFrame(stream, 0x8, payload);
                            client.Close();
                            return;
                        case 0x9:                // ping -> pong
                            SendFrame(stream, 0xA, payload);
                            break;
                        default:
                            Debug.Log($"WS other frame: opcode={opcode}, {payload.Length} bytes");
                            break;
                    }
                }
            }
        }
        catch { /* connection dropped */ }

        wsClients.TryRemove(client, out _);
        Debug.Log("Page disconnected.");
        client.Close();
    }

    // Attempts to parse one complete frame from the front of `pending`.
    // Returns false (and leaves the buffer untouched) if the frame isn't complete yet.
    bool TryParseFrame(List<byte> pending, out int opcode, out byte[] payload)
    {
        opcode = 0; payload = null;
        int pos = 0;

        if (pending.Count < 2) return false;
        int b0 = pending[pos++];
        int b1 = pending[pos++];

        opcode = b0 & 0x0F;
        int rsv = b0 & 0x70;
        bool masked = (b1 & 0x80) != 0;
        ulong len = (ulong)(b1 & 0x7F);

        if (len == 126)
        {
            if (pending.Count < pos + 2) return false;
            len = (ulong)((pending[pos] << 8) | pending[pos + 1]);
            pos += 2;
        }
        else if (len == 127)
        {
            if (pending.Count < pos + 8) return false;
            len = 0;
            for (int i = 0; i < 8; i++) len = (len << 8) | (ulong)pending[pos + i];
            pos += 8;
        }

        if (rsv != 0) throw new InvalidOperationException("Unexpected RSV bits (compressed frame?)");

        byte[] mask = new byte[4];
        if (masked)
        {
            if (pending.Count < pos + 4) return false;
            for (int i = 0; i < 4; i++) mask[i] = pending[pos + i];
            pos += 4;
        }

        if (pending.Count < pos + (int)len) return false;  // wait for the rest of the payload

        payload = new byte[len];
        for (int i = 0; i < (int)len; i++)
            payload[i] = (byte)(pending[pos + i] ^ mask[i % 4]);

        // Consume the frame from the buffer
        pending.RemoveRange(0, pos + (int)len);
        return true;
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
