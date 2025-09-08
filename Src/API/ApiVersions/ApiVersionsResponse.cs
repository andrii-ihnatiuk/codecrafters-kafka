using System.Buffers.Binary;
using CodeCraftersKafka.Constants;
using CodeCraftersKafka.Contracts;

namespace CodeCraftersKafka.API.ApiVersions;

public class ApiVersionsResponse : IKafkaResponseBody
{
	public int SizeInBytes => sizeof(ErrorCode)
							  + sizeof(byte) + SupportedApiVersions.Length * ApiVersionModel.SizeInBytes
							  + sizeof(int)
							  + sizeof(byte); // tag buffer

	public ErrorCode ErrorCode { get; set; } = ErrorCode.None;

	public required ApiVersionModel[] SupportedApiVersions { get; init; }

	public int ThrottleTimeMs { get; set; }

	public int WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		int offset = 0;
		BinaryPrimitives.WriteInt16BigEndian(buffer, (short)ErrorCode);
		offset += sizeof(ErrorCode);

		buffer[offset++] = (byte)(SupportedApiVersions.Length + 1);

		for (int i = 0; i < SupportedApiVersions.Length; i++)
		{
			SupportedApiVersions[i].WriteBytes(buffer.Slice(offset, ApiVersionModel.SizeInBytes));
			offset += ApiVersionModel.SizeInBytes;
		}

		BinaryPrimitives.WriteInt32BigEndian(buffer[offset..], ThrottleTimeMs);
		offset += sizeof(int);

		buffer[offset] = 0; // tag buffer

		return offset;
	}
}