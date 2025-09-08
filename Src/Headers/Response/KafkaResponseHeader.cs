using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.Headers.Response;

[method: SetsRequiredMembers]
public record KafkaResponseHeader(int CorrelationId) : IBinarySerializable
{
	public required int CorrelationId { get; init; } = CorrelationId;

	public virtual int SizeInBytes => sizeof(int);

	public virtual int WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		BinaryPrimitives.WriteInt32BigEndian(buffer, CorrelationId);

		return sizeof(int);
	}
}