namespace CodeCraftersKafka.Contracts;

public interface IBinarySerializable
{
	/// <summary>
	/// Writes the object to the provided buffer.
	/// </summary>
	/// <param name="buffer">Buffer to write to.</param>
	/// <returns>The number of written bytes.</returns>
	int WriteBytes(Span<byte> buffer);
}