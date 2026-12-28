package io.opentelemetry.javaagent.instrumentation.nifi.it;

import java.net.URI;
import java.util.Map;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketAlreadyOwnedByYouException;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * The S3-compatible object store of docker/compose.yml (service {@code minio}), seen from the host
 * running the tests. NiFi reaches the same store as {@link #NIFI_ENDPOINT}.
 */
final class ObjectStore implements AutoCloseable {
  static final String ACCESS_KEY = "test-access-key";
  static final String SECRET_KEY = "test-secret-key";
  static final String REGION = "us-east-1";

  /** The store as the NiFi container sees it. */
  static final String NIFI_ENDPOINT = "http://minio:9000";

  private final S3Client s3;

  ObjectStore(URI endpoint) {
    s3 =
        S3Client.builder()
            .endpointOverride(endpoint)
            .region(Region.of(REGION))
            .credentialsProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
            .forcePathStyle(true)
            .httpClient(UrlConnectionHttpClient.create())
            .build();
  }

  void createBucket(String bucket) {
    try {
      s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
    } catch (BucketAlreadyOwnedByYouException e) {
      // already there
    }
  }

  /** Stores an object with user metadata (the {@code x-amz-meta-*} headers). */
  void put(String bucket, String key, String content, Map<String, String> userMetadata) {
    s3.putObject(
        PutObjectRequest.builder().bucket(bucket).key(key).metadata(userMetadata).build(),
        RequestBody.fromString(content));
  }

  @Override
  public void close() {
    s3.close();
  }
}
