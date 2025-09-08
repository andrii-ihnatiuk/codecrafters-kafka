using CodeCraftersKafka.Constants;

namespace CodeCraftersKafka.Headers.Request;

public class KafkaRequestHeader
{
	public ApiKey RequestApiKey { get; set; }

	public short RequestApiVersion { get; set; }

	public int CorrelationId { get; set; }

	public string? ClientId { get; set; }
}