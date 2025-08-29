using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using CodeCraftersKafka;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Util;

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();
using var client = await server.AcceptTcpClientAsync();
Console.WriteLine($"Client connected from {client.Client.RemoteEndPoint}.");

await using var stream = client.GetStream();

int messageSize = await ReadMessageSize(stream);
byte[] requestBuffer = new byte[messageSize];
await stream.ReadExactlyAsync(requestBuffer, 0, requestBuffer.Length);

KafkaRequest request = KafkaRequestParser.Parse(requestBuffer);
IKafkaRequestHandler handler = KafkaRequestHandlerFactory
	.CreateHandler(request.Header.RequestApiKey, request.Header.RequestApiVersion);

IKafkaResponse response = handler.Handle(request);
response.Header.CorrelationId = request.Header.CorrelationId;

byte[] messageSizeBuffer = new byte[4];
BinaryPrimitives.WriteInt32BigEndian(messageSizeBuffer, response.SizeInBytes);
await stream.WriteAsync(messageSizeBuffer);
await stream.WriteAsync(response.ToBytesArray());
return;

async Task<int> ReadMessageSize(NetworkStream requestStream)
{
	byte[] sizeBuffer = new byte[4];
	int bytesRead = 0;
	while (bytesRead < 4)
	{
		int read = await requestStream.ReadAsync(sizeBuffer.AsMemory(bytesRead, 4 - bytesRead));
		if (read == 0)
		{
			throw new Exception("Connection closed before reading message size.");
		}

		bytesRead += read;
	}

	return BinaryPrimitives.ReadInt32BigEndian(sizeBuffer);
}