using System.Text;

namespace CodeCraftersKafka.API.DescribeTopicPartitions.Request.Models;

public readonly struct TopicPartitionsRequestDto
{
	public string Name { get; init; }

	public static TopicPartitionsRequestDto FromBytes(ReadOnlySpan<byte> bytes, out int bytesRead)
	{
		int offset = 0;
		byte nameLength = (byte)(bytes[offset++] - 1);

		string name = Encoding.UTF8.GetString(bytes.Slice(offset, nameLength));
		offset += nameLength;

		bytesRead = offset + 1; // +1 for the tag buffer

		return new TopicPartitionsRequestDto
		{
			Name = name
		};
	}
}