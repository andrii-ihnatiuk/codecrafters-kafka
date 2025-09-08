namespace CodeCraftersKafka.Contracts;

public interface IKafkaRequestBodyParser
{
	static abstract IKafkaRequestBody Parse(ReadOnlySpan<byte> bytes, short apiVersion, out int processedBytes);
}