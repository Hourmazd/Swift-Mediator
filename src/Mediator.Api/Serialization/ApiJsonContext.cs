using System.Text.Json.Serialization;
using Mediator.Core.Domain;

namespace Mediator.Api.Serialization;

[JsonSerializable(typeof(MediationRequest))]
[JsonSerializable(typeof(MediationResponse))]
internal sealed partial class ApiJsonContext : JsonSerializerContext { }
