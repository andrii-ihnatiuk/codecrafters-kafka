using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();
using var client = await server.AcceptTcpClientAsync();
Console.WriteLine($"Client connected from {client.Client.RemoteEndPoint}.");

using var stream = client.GetStream();

await stream.ReadExactlyAsync(ArraySegment<byte>.Empty);

byte[] buffer = new byte[8];
BinaryPrimitives.WriteInt32BigEndian(buffer.AsSpan(0), 0);
BinaryPrimitives.WriteInt32BigEndian(buffer.AsSpan(4), 7);
await stream.WriteAsync(buffer);