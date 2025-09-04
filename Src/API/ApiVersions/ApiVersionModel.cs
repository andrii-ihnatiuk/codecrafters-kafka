using System.Buffers.Binary;
using CodeCraftersKafka.Constants;

namespace CodeCraftersKafka.API.ApiVersions;

public struct ApiVersionModel
{
	public ApiKey ApiKey { get; set; }

	public short MinVersion { get; set; }

	public short MaxVersion { get; set; }

	public static int SizeInBytes => sizeof(ApiKey)
									 + sizeof(short)
									 + sizeof(short)
									 + sizeof(byte); // tag buffer

	public void WriteBytes(Span<byte> buffer)
	{
		if (buffer.Length < SizeInBytes)
		{
			throw new ArgumentException($"Buffer must be at least {SizeInBytes} bytes long.", nameof(buffer));
		}

		int offset = 0;
		BinaryPrimitives.WriteInt16BigEndian(buffer, (short)ApiKey);
		offset += sizeof(ApiKey);

		BinaryPrimitives.WriteInt16BigEndian(buffer[offset..], MinVersion);
		offset += sizeof(short);

		BinaryPrimitives.WriteInt16BigEndian(buffer[offset..], MaxVersion);
		offset += sizeof(short);

		buffer[offset] = 0; // tag buffer
	}
}