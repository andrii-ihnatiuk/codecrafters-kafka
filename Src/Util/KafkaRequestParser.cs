using System.Buffers.Binary;
using System.Text;
using CodeCraftersKafka.API.ApiVersions;
using CodeCraftersKafka.API.DescribeTopicPartitions.Request;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers.Request;

namespace CodeCraftersKafka.Util;

public static class KafkaRequestParser
{
	public static KafkaRequest<IKafkaRequestBody> Parse(ReadOnlySpan<byte> bytes)
	{
		KafkaRequestHeader header = ParseHeader(bytes, out int headerBytesCount);
		IKafkaRequestBody body = ParseBody(bytes[headerBytesCount..], header, out int _);

		return new KafkaRequest<IKafkaRequestBody>
		{
			Header = header,
			Body = body
		};
	}

	private static KafkaRequestHeader ParseHeader(ReadOnlySpan<byte> bytes, out int processedBytes)
	{
		KafkaRequestHeader header = new KafkaRequestHeader();

		int offset = 0;
		header.RequestApiKey = (ApiKey)BinaryPrimitives.ReadInt16BigEndian(bytes);
		offset += sizeof(short);

		header.RequestApiVersion = BinaryPrimitives.ReadInt16BigEndian(bytes.Slice(offset, sizeof(short)));
		offset += sizeof(short);

		header.CorrelationId = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(offset, sizeof(int)));
		offset += sizeof(int);

		short clientIdLen = BinaryPrimitives.ReadInt16BigEndian(bytes.Slice(offset, sizeof(short)));
		offset += sizeof(short);

		if (clientIdLen != -1)
		{
			header.ClientId = Encoding.UTF8.GetString(bytes.Slice(offset, clientIdLen));
			offset += clientIdLen;
		}

		processedBytes = offset + 1; // +1 for the tag buffer which we do not use

		return header;
	}

	private static IKafkaRequestBody ParseBody(
		ReadOnlySpan<byte> bytes,
		KafkaRequestHeader header,
		out int processedBytes)
	{
		IKafkaRequestBody body = header.RequestApiKey switch
		{
			ApiKey.ApiVersions => ApiVersionsRequest.Parse(bytes, header.RequestApiVersion, out processedBytes),
			ApiKey.DescribeTopicPartitions => DescribeTopicPartitionsRequest.Parse(bytes, header.RequestApiVersion, out processedBytes),
			_ => throw new NotSupportedException($"API key {header.RequestApiKey} is not supported.")
		};

		return body;
	}
}