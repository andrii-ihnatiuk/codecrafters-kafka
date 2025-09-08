using System.Text;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.ApiVersions;

public partial class ApiVersionsRequest : IKafkaRequestBody
{
	public string ClientSoftwareName { get; init; } = string.Empty;

	public string ClientSoftwareVersion { get; init; } = string.Empty;
}

public partial class ApiVersionsRequest : IKafkaRequestBodyParser
{
	public static IKafkaRequestBody Parse(ReadOnlySpan<byte> bytes, short apiVersion, out int processedBytes)
	{
		// Do not care about apiVersion for now
		int offset = 0;

		int clientSoftwareNameLength = bytes[offset++] - 1;
		string clientSoftwareName = Encoding.UTF8.GetString(bytes.Slice(offset, clientSoftwareNameLength));
		offset += clientSoftwareNameLength;

		int clientSoftwareVersionLength = bytes[offset++] - 1;
		string clientSoftwareVersion = Encoding.UTF8.GetString(bytes.Slice(offset, clientSoftwareVersionLength));
		offset += clientSoftwareVersionLength;

		processedBytes = offset;

		return new ApiVersionsRequest()
		{
			ClientSoftwareName = clientSoftwareName,
			ClientSoftwareVersion = clientSoftwareVersion
		};
	}
}