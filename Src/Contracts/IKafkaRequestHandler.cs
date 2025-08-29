namespace CodeCraftersKafka.Contracts;

public interface IKafkaRequestHandler<TBody> : IKafkaRequestHandler where TBody : IKafkaResponseBody
{
	new KafkaResponse<TBody> Handle(KafkaRequest request);
}

public interface IKafkaRequestHandler
{
	IKafkaResponse Handle(KafkaRequest request);
}