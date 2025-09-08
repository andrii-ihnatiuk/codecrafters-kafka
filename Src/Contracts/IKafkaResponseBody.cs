namespace CodeCraftersKafka.Contracts;

public interface IKafkaResponseBody : IBinarySerializable
{
	int SizeInBytes { get; }
}