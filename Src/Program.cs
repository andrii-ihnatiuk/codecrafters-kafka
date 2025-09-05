using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using CodeCraftersKafka;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers;
using CodeCraftersKafka.Util;

using TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

while (true)
{
	TcpClient client = await server.AcceptTcpClientAsync();
	Console.WriteLine($"Client connected from {client.Client.RemoteEndPoint}.");

	_ = Task.Run(() => HandleClientConnectionAsync(client));
}

async Task HandleClientConnectionAsync(TcpClient tcpClient)
{
	using TcpClient client = tcpClient;
	await using NetworkStream stream = client.GetStream();

	while (true)
	{
		Memory<byte> requestBuffer;
		try
		{
			requestBuffer = await ReadClientRequestAsync(stream);
		}
		catch (Exception ex)
		{
			Console.Error.WriteLine($"Error reading from stream: {ex.Message}");
			break;
		}

		KafkaRequest<IKafkaRequestBody> request = KafkaRequestParser.Parse(requestBuffer.Span);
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
	}
}

async Task<Memory<byte>> ReadClientRequestAsync(NetworkStream stream)
{
	int bytesRead = 0;
	int messageSize = 4; // First read the size of the message
	Memory<byte> buffer = new byte[messageSize];
	bool hasReadMessageSize = false;

	while (bytesRead < messageSize)
	{
		int read = await stream.ReadAsync(buffer.Slice(bytesRead, messageSize - bytesRead));
		if (read == 0)
		{
			break;
		}

		bytesRead += read;
		if (!hasReadMessageSize && bytesRead == messageSize)
		{
			messageSize = BinaryPrimitives.ReadInt32BigEndian(buffer.Span);
			bytesRead = 0; // reset for reading the actual message
			buffer = new byte[messageSize];
			hasReadMessageSize = true;
		}
	}

	if (bytesRead < messageSize)
	{
		throw new Exception("Client disconnected");
	}

	return buffer;
}