using System.Buffers.Binary;
using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka.Util;

public static class KafkaRequestParser
{
	public static KafkaRequest Parse(ReadOnlySpan<byte> bytes)
	{
		KafkaRequest request = new KafkaRequest
		{
			Header = ParseHeader(bytes, out int processedBytes)
		};

		return request;
	}

	private static KafkaRequestHeader ParseHeader(ReadOnlySpan<byte> bytes, out int processedBytes)
	{
		KafkaRequestHeader header = new KafkaRequestHeader();

		int offset = 0;
		header.RequestApiKey = BinaryPrimitives.ReadInt16BigEndian(bytes);
		offset += sizeof(short);

		header.RequestApiVersion = BinaryPrimitives.ReadInt16BigEndian(bytes.Slice(offset, 2));
		offset += sizeof(short);

		header.CorrelationId = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(offset, 4));
		offset += sizeof(int);

		short clientIdLen = BinaryPrimitives.ReadInt16BigEndian(bytes.Slice(offset, 2));
		offset += sizeof(short);

		if (clientIdLen != -1)
		{
			header.ClientId = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(offset, 4)).ToString();
			offset += sizeof(int);
		}

		processedBytes = offset;

		return header;
	}
}