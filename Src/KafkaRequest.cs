using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka;

public class KafkaRequest
{
	public required KafkaRequestHeader Header { get; init; }
}