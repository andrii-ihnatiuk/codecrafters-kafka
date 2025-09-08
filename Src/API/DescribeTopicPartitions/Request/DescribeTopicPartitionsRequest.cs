using System.Buffers.Binary;
using CodeCraftersKafka.API.DescribeTopicPartitions.Request.Models;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.DescribeTopicPartitions.Request;

public partial class DescribeTopicPartitionsRequest : IKafkaRequestBody
{
	public required TopicPartitionsRequestDto[] Topics { get; init; }

	public int ResponsePartitionLimit { get; init; }
}

public partial class DescribeTopicPartitionsRequest : IKafkaRequestBodyParser
{
	public static IKafkaRequestBody Parse(ReadOnlySpan<byte> bytes, short apiVersion, out int processedBytes)
	{
		int offset = 0;
		byte topicsCount = (byte)(bytes[offset++] - 1);
		TopicPartitionsRequestDto[] topics = new TopicPartitionsRequestDto[topicsCount];
		for (int i = 0; i < topicsCount; i++)
		{
			topics[i] = TopicPartitionsRequestDto.FromBytes(bytes[offset..], out int topicBytesRead);
			offset += topicBytesRead;
		}

		int responsePartitionLimit = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(offset, sizeof(int)));
		offset += sizeof(int);
		offset += 2; // 2 bytes for cursor and tag buffer

		processedBytes = offset;

		return new DescribeTopicPartitionsRequest
		{
			Topics = topics,
			ResponsePartitionLimit = responsePartitionLimit
		};
	}
}