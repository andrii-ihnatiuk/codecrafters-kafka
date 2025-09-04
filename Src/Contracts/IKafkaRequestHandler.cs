namespace CodeCraftersKafka.Contracts;

public interface IKafkaRequestHandler<TRequest, out TResponse> : IKafkaRequestHandler
	where TResponse : IKafkaResponseBody
	where TRequest : IKafkaRequestBody
{
	TResponse Handle(KafkaRequest<TRequest> request);
}

public interface IKafkaRequestHandler
{
	IKafkaResponseBody Handle(KafkaRequest<IKafkaRequestBody> request);
}