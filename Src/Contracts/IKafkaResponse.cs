using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka.Contracts;

public interface IKafkaResponse
{
	public KafkaResponseHeader Header { get; init; }

	public IKafkaResponseBody Body { get; }

	public int SizeInBytes { get; }

	public void WriteBytes(Span<byte> buffer);
}