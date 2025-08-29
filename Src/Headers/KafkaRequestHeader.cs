namespace CodeCraftersKafka.Headers;

public class KafkaRequestHeader
{
	public short RequestApiKey { get; set; }

	public short RequestApiVersion { get; set; }

	public int CorrelationId { get; set; }

	public string? ClientId { get; set; }
}