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
import software.amazon.awssdk.services.s3.model.DeleteBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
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

  /** The number of objects in the bucket (the first 1000 at most). */
  int objectCount(String bucket) {
    return s3.listObjectsV2(ListObjectsV2Request.builder().bucket(bucket).build()).contents().size();
  }

  /** Deletes the objects of the bucket and the bucket itself, if it exists. */
  void deleteBucketWithObjects(String bucket) {
    try {
      for (var object :
          s3.listObjectsV2(ListObjectsV2Request.builder().bucket(bucket).build()).contents()) {
        s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(object.key()).build());
      }
      s3.deleteBucket(DeleteBucketRequest.builder().bucket(bucket).build());
    } catch (NoSuchBucketException e) {
      // nothing to delete
    }
  }

  /** Stores a file as an object, streaming it from disk. */
  void putFile(String bucket, String key, java.nio.file.Path file) {
    s3.putObject(PutObjectRequest.builder().bucket(bucket).key(key).build(), RequestBody.fromFile(file));
  }

  /** Stores an object with binary content. */
  void putBytes(String bucket, String key, byte[] content) {
    s3.putObject(
        PutObjectRequest.builder().bucket(bucket).key(key).build(), RequestBody.fromBytes(content));
  }

  @Override
  public void close() {
    s3.close();
  }
}
