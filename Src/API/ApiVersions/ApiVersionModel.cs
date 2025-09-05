using System.Buffers.Binary;
using CodeCraftersKafka.Constants;

namespace CodeCraftersKafka.API.ApiVersions;

public readonly struct ApiVersionModel
{
	public ApiKey ApiKey { get; init; }

	public short MinVersion { get; init; }

	public short MaxVersion { get; init; }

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