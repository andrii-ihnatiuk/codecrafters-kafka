using System.Buffers.Binary;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.ApiVersions;

public class ApiVersionsResponse : IKafkaResponseBody
{
	public int SizeInBytes => sizeof(ErrorCode);

	public ErrorCode ErrorCode { get; set; }

	public void WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		BinaryPrimitives.WriteInt16BigEndian(buffer, (short)ErrorCode);
	}
}