using System.Buffers.Binary;
using System.Runtime.Serialization;
using System.Text;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.DescribeTopicPartitions.Response.Models;

public readonly struct TopicPartitionsResponseDto() : IBinarySerializable
{
	public int SizeInBytes => sizeof(ErrorCode)
							  + 1 + Encoding.UTF8.GetByteCount(Name)
							  + 16 // Topic ID (Guid)
							  + 1 // IsInternal
							  + 1 // Partitions Array
							  + sizeof(int) // AuthorizedOperations
							  + 1; // Tag Buffer


	public ErrorCode ErrorCode { get; init; } = ErrorCode.None;

	public required string Name { get; init; }

	public required Guid Id { get; init; }

	public required bool IsInternal { get; init; }

	public int AuthorizedOperations { get; init; }

	public int WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		int offset = 0;
		BinaryPrimitives.WriteInt16BigEndian(buffer, (short)ErrorCode);
		offset += sizeof(ErrorCode);

		int nameBytesCount = Encoding.UTF8.GetBytes(Name, buffer[++offset..]);
		buffer[offset - 1] = (byte)((byte)nameBytesCount + 1);
		offset += nameBytesCount;

		if (!Id.TryWriteBytes(buffer[offset..]))
		{
			throw new SerializationException("Failed to write Topic ID.");
		}

		offset += 16;

		buffer[offset++] = IsInternal ? (byte)1 : (byte)0;

		buffer[offset++] = 1; // Partitions Array length (empty array)

		BinaryPrimitives.WriteInt32BigEndian(buffer[offset..], AuthorizedOperations);
		offset += sizeof(int);

		buffer[offset++] = 0; // Tag Buffer

		return offset;
	}
}