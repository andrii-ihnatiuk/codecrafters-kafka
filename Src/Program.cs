using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using CodeCraftersKafka;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers;
using CodeCraftersKafka.Util;

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();
using TcpClient client = await server.AcceptTcpClientAsync();
Console.WriteLine($"Client connected from {client.Client.RemoteEndPoint}.");

await using NetworkStream stream = client.GetStream();

int messageSize = await ReadMessageSize(stream);
byte[] requestBuffer = new byte[messageSize];
await stream.ReadExactlyAsync(requestBuffer, 0, requestBuffer.Length);

KafkaRequest<IKafkaRequestBody> request = KafkaRequestParser.Parse(requestBuffer);
IKafkaRequestHandler handler = KafkaRequestHandlerFactory
	.CreateHandler(request.Header.RequestApiKey, request.Header.RequestApiVersion);

IKafkaResponseBody responseBody = handler.Handle(request);
var response = new KafkaResponse<IKafkaResponseBody>()
{
	Header = new KafkaResponseHeader { CorrelationId = request.Header.CorrelationId },
	Body = responseBody
};

byte[] responseBuffer = new byte[sizeof(int) + response.SizeInBytes];
BinaryPrimitives.WriteInt32BigEndian(responseBuffer, response.SizeInBytes);
response.WriteBytes(responseBuffer.AsSpan()[sizeof(int)..]);

await stream.WriteAsync(responseBuffer);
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