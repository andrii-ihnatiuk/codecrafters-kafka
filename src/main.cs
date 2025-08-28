using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();
using var client = await server.AcceptTcpClientAsync();
Console.WriteLine($"Client connected from {client.Client.RemoteEndPoint}.");

using var stream = client.GetStream();

byte[] messageSizeBuffer = new byte[4];
await stream.ReadExactlyAsync(messageSizeBuffer, 0, messageSizeBuffer.Length);
int messageSize = BinaryPrimitives.ReadInt32BigEndian(messageSizeBuffer);

byte[] requestBuffer = new byte[messageSize];
await stream.ReadExactlyAsync(requestBuffer, 0, requestBuffer.Length);
short requestApiKey = BinaryPrimitives.ReadInt16BigEndian(requestBuffer);
short requestApiVersion = BinaryPrimitives.ReadInt16BigEndian(requestBuffer.AsSpan(2, 2));
int correlationId = BinaryPrimitives.ReadInt32BigEndian(requestBuffer.AsSpan(4, 4));
short clientIdLen = BinaryPrimitives.ReadInt16BigEndian(requestBuffer.AsSpan(8, 2));
int clientId = -1;
if (clientIdLen != -1)
{
	clientId = BinaryPrimitives.ReadInt32BigEndian(requestBuffer.AsSpan(10, 4));
}

int responseSize = sizeof(int) + sizeof(int);
byte[] responseBuffer = new byte[responseSize];
BinaryPrimitives.WriteInt32BigEndian(responseBuffer.AsSpan(0), 0);
BinaryPrimitives.WriteInt32BigEndian(responseBuffer.AsSpan(4), correlationId);

await stream.WriteAsync(responseBuffer);