using CodeCraftersKafka.API.ApiVersions;
using CodeCraftersKafka.API.DescribeTopicPartitions;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.Util;

public static class KafkaRequestHandlerFactory
{
	public static IKafkaRequestHandler CreateHandler(ApiKey apiKey, short apiVersion)
	{
		return (apiKey, apiVersion) switch
		{
			(ApiKey.ApiVersions, _) => new ApiVersionsRequestHandler(), // Don't care about versions for now
			(ApiKey.DescribeTopicPartitions, _) => new DescribeTopicPartitionRequestHandler(),
			_ => throw new NotSupportedException($"API key {apiKey} with version {apiVersion} is not supported.")
		};
	}
}