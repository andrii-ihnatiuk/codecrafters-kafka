using CodeCraftersKafka.API.DescribeTopicPartitions.Request;
using CodeCraftersKafka.API.DescribeTopicPartitions.Response;
using CodeCraftersKafka.API.DescribeTopicPartitions.Response.Models;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers.Response;

namespace CodeCraftersKafka.API.DescribeTopicPartitions;

public class DescribeTopicPartitionRequestHandler
	: IKafkaRequestHandler<DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse>
{
	public IKafkaResponse<DescribeTopicPartitionsResponse> Handle(KafkaRequest<DescribeTopicPartitionsRequest> request)
	{
		var responseBody = new DescribeTopicPartitionsResponse
		{
			ThrottleTimeMs = 0,
			Topics = request.Body.Topics.Select(topic => new TopicPartitionsResponseDto
			{
				ErrorCode = ErrorCode.UnknownTopicOrPartition,
				Name = topic.Name,
				Id = Guid.Empty,
				IsInternal = false,
				AuthorizedOperations = 0
			}).ToArray()
		};

		return new KafkaResponse<DescribeTopicPartitionsResponse>()
		{
			Header = new KafkaResponseHeaderV1(request.Header.CorrelationId),
			Body = responseBody
		};
	}

	public IKafkaResponse<IKafkaResponseBody> Handle(KafkaRequest<IKafkaRequestBody> request)
	{
		if (request.Body is not DescribeTopicPartitionsRequest describeRequest)
		{
			throw new ArgumentException($"Invalid request body type. Expected {nameof(DescribeTopicPartitionsRequest)}.", nameof(request));
		}

		return Handle(new KafkaRequest<DescribeTopicPartitionsRequest>(request.Header, describeRequest));
	}
}