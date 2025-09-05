using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.ApiVersions;

public class ApiVersionsRequestHandler : IKafkaRequestHandler<ApiVersionsRequest, ApiVersionsResponse>
{
	public ApiVersionsResponse Handle(KafkaRequest<ApiVersionsRequest> request)
	{
		var response = new ApiVersionsResponse()
		{
			SupportedApiVersions = GetSupportedApiVersions()
		};

		if (!IsSupportedApiVersion(request.Header.RequestApiVersion))
		{
			response.ErrorCode = ErrorCode.UnsupportedVersion;
		}

		return response;
	}

	public IKafkaResponseBody Handle(KafkaRequest<IKafkaRequestBody> request)
	{
		if (request.Body is not ApiVersionsRequest apiVersionsRequest)
		{
			throw new ArgumentException("Invalid request body type.", nameof(request));
		}

		return Handle(new KafkaRequest<ApiVersionsRequest>(request.Header, apiVersionsRequest));
	}

	private static ApiVersionModel[] GetSupportedApiVersions()
	{
		return
		[
			new ApiVersionModel()
			{
				ApiKey = ApiKey.ApiVersions,
				MaxVersion = 4,
				MinVersion = 1
			},
			new ApiVersionModel()
			{
				ApiKey = ApiKey.DescribeTopicPartitions,
				MaxVersion = 0,
				MinVersion = 0
			}
		];
	}

	private static bool IsSupportedApiVersion(int version)
	{
		return version is >= 0 and <= 4;
	}
}