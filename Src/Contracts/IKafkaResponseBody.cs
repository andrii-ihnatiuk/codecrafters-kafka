using CodeCraftersKafka.Constants;

namespace CodeCraftersKafka.Contracts;

public interface IKafkaResponseBody
{
	int SizeInBytes { get; }

	public ErrorCode ErrorCode { get; set; }
}