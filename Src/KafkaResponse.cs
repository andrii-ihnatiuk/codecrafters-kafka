using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka;

public readonly struct KafkaResponse<TBody> : IKafkaResponse where TBody : IKafkaResponseBody
{
	public required KafkaResponseHeader Header { get; init; }

	IKafkaResponseBody IKafkaResponse.Body => Body;

	public required TBody Body { get; init; }

	public int SizeInBytes => KafkaResponseHeader.SizeInBytes + Body.SizeInBytes;

	public void WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		Header.WriteBytes(buffer[..KafkaResponseHeader.SizeInBytes]);
		Body.WriteBytes(buffer.Slice(KafkaResponseHeader.SizeInBytes, Body.SizeInBytes));
	}
}