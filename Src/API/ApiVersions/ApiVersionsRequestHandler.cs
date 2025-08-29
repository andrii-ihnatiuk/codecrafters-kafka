using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka.API.ApiVersions;

public class ApiVersionsRequestHandler : IKafkaRequestHandler<ApiVersionsResponse>
{
	public KafkaResponse<ApiVersionsResponse> Handle(KafkaRequest request)
	{
		var response = new KafkaResponse<ApiVersionsResponse>()
		{
			Header = new KafkaResponseHeader(),
			Body = new ApiVersionsResponse()
		};

		if (!IsSupportedApiVersion(request.Header.RequestApiVersion))
		{
			response.Body.ErrorCode = ErrorCode.UnsupportedVersion;
		}

		return response;
	}

	private static bool IsSupportedApiVersion(int version)
	{
		return version is >= 0 and <= 4;
	}

	IKafkaResponse IKafkaRequestHandler.Handle(KafkaRequest request) => Handle(request);
}