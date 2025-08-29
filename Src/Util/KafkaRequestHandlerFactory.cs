using CodeCraftersKafka.API.ApiVersions;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.Util;

public static class KafkaRequestHandlerFactory
{
	public static IKafkaRequestHandler CreateHandler(short apiKey, short apiVersion)
	{
		return (apiKey, apiVersion) switch
		{
			(18, _) => new ApiVersionsRequestHandler(), // Don't care about versions for now
			_ => throw new NotSupportedException($"API key {apiKey} with version {apiVersion} is not supported.")
		};
	}
}