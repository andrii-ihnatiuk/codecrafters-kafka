using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers.Response;

namespace CodeCraftersKafka;

public class KafkaResponse<TBody> : IKafkaResponse<TBody> where TBody : IKafkaResponseBody
{
	public required KafkaResponseHeader Header { get; init; }

	public required TBody Body { get; init; }

	public int SizeInBytes => Header.SizeInBytes + Body.SizeInBytes;

	public void WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		Header.WriteBytes(buffer[..Header.SizeInBytes]);
		Body.WriteBytes(buffer.Slice(Header.SizeInBytes, Body.SizeInBytes));
	}
}