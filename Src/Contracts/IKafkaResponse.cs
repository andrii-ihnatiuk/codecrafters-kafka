using CodeCraftersKafka.Headers.Response;

namespace CodeCraftersKafka.Contracts;

public interface IKafkaResponse<out TBody> where TBody : IKafkaResponseBody
{
	public KafkaResponseHeader Header { get; init; }

	public TBody Body { get; }

	public int SizeInBytes { get; }

	public void WriteBytes(Span<byte> buffer);
}