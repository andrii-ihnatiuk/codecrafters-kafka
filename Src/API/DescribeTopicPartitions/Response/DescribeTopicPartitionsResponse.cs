using System.Buffers.Binary;
using CodeCraftersKafka.API.DescribeTopicPartitions.Response.Models;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.DescribeTopicPartitions.Response;

public class DescribeTopicPartitionsResponse : IKafkaResponseBody
{
	public int SizeInBytes => sizeof(int) // ThrottleTimeMs
							  + 1 + Topics.Sum(topic => topic.SizeInBytes) // Topics + length
							  + 1 // Next Cursor
							  + 1; // Tag Buffer

	public int ThrottleTimeMs { get; init; }

	public required TopicPartitionsResponseDto[] Topics { get; init; }

	public int WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		int offset = 0;
		BinaryPrimitives.WriteInt32BigEndian(buffer, ThrottleTimeMs);
		offset += sizeof(int);

		buffer[offset++] = (byte)((byte)Topics.Length + 1);
		foreach (TopicPartitionsResponseDto topic in Topics)
		{
			topic.WriteBytes(buffer[offset..]);
			offset += topic.SizeInBytes;
		}

		buffer[offset++] = 0xFF; // Next Cursor (null)
		buffer[offset++] = 0; // Tag Buffer

		return offset;
	}
}