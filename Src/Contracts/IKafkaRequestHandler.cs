namespace CodeCraftersKafka.Contracts;

public interface IKafkaRequestHandler<TRequest, out TResponse> : IKafkaRequestHandler
	where TRequest : IKafkaRequestBody
	where TResponse : IKafkaResponseBody
{
	IKafkaResponse<TResponse> Handle(KafkaRequest<TRequest> request);
}

public interface IKafkaRequestHandler
{
	IKafkaResponse<IKafkaResponseBody> Handle(KafkaRequest<IKafkaRequestBody> request);
}