using System.Buffers.Binary;

namespace CodeCraftersKafka.Headers;

public readonly struct KafkaResponseHeader
{
	public required int CorrelationId { get; init; }

	public static int SizeInBytes => sizeof(int);

	public void WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		BinaryPrimitives.WriteInt32BigEndian(buffer, CorrelationId);
	}
}