using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.ApiVersions;

public class ApiVersionsResponse : IKafkaResponseBody
{
	public int SizeInBytes => sizeof(short);

	public ErrorCode ErrorCode { get; set; }
}