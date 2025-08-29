using System.Buffers.Binary;

namespace CodeCraftersKafka.Headers;

public class KafkaResponseHeader
{
	public int CorrelationId { get; set; }

	public static int SizeInBytes => sizeof(int);

	public byte[] ToBytesArray()
	{
		byte[] bytes = new byte[SizeInBytes];
		BinaryPrimitives.WriteInt32BigEndian(bytes, CorrelationId);

		return bytes;
	}
}