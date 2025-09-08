using System.Diagnostics.CodeAnalysis;

namespace CodeCraftersKafka.Headers.Response;

[method: SetsRequiredMembers]
public record KafkaResponseHeaderV1(int CorrelationId) : KafkaResponseHeader(CorrelationId)
{
	public override int SizeInBytes => base.SizeInBytes
									   + 1; // Tag buffer

	public override int WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		int offset = base.WriteBytes(buffer);
		buffer[offset++] = 0; // No tags

		return offset;
	}
}