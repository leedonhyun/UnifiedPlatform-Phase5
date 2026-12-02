namespace UnifiedPlatform.Storage.S3;

public sealed record S3StorageOptions(
    string Endpoint,
    string BucketName,
    string AccessKey,
    string SecretKey,
    string Region = "us-east-1",
    bool ForcePathStyle = true
);
