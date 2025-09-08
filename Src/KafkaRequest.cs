using System.Diagnostics.CodeAnalysis;
using CodeCraftersKafka.Headers.Request;

namespace CodeCraftersKafka;

[method: SetsRequiredMembers]
public readonly struct KafkaRequest<TBody>(KafkaRequestHeader header, TBody body)
{
	public required KafkaRequestHeader Header { get; init; } = header;

	public required TBody Body { get; init; } = body;
}