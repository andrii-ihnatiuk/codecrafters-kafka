using CodeCraftersKafka.Contracts;
using CodeCraftersKafka.Headers;

namespace CodeCraftersKafka;

public class KafkaResponse<TBody> : IKafkaResponse where TBody : IKafkaResponseBody
{
	public required KafkaResponseHeader Header { get; init; }

	IKafkaResponseBody IKafkaResponse.Body => Body;

	public required TBody Body { get; init; }

	public int SizeInBytes => KafkaResponseHeader.SizeInBytes + Body.SizeInBytes;

	public byte[] ToBytesArray()
	{
		MemoryStream memoryStream = new MemoryStream(SizeInBytes + sizeof(int));
		memoryStream.Write(Header.ToBytesArray());

		return memoryStream.ToArray();
	}
}