package io.opentelemetry.javaagent.instrumentation.nifi.it;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * The Kafka broker of docker/compose.yml (service {@code kafka}), seen from the host running the tests. NiFi reaches
 * the same broker as {@link #NIFI_BOOTSTRAP}.
 */
final class KafkaBroker implements AutoCloseable {
  /** The broker as the NiFi container sees it. */
  static final String NIFI_BOOTSTRAP = "kafka:9092";

  /** A record with its headers (the value of the last header of each name). */
  record Message(String value, Map<String, String> headers) {}

  private final String bootstrapServers;
  private Admin admin;
  private KafkaProducer<String, String> producer;

  /** @param bootstrapServers the broker as the host sees it, for example {@code localhost:9094} */
  KafkaBroker(String bootstrapServers) {
    this.bootstrapServers = bootstrapServers;
  }

  /** Creates a topic with one partition (one partition keeps the order of the records). */
  synchronized void createTopic(String topic) {
    if (admin == null) {
      Properties properties = new Properties();
      properties.put("bootstrap.servers", bootstrapServers);
      admin = Admin.create(properties);
    }
    try {
      admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
    } catch (ExecutionException e) {
      if (!(e.getCause() instanceof TopicExistsException)) {
        throw new IllegalStateException("Cannot create topic " + topic, e.getCause());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** Publishes one record with the given headers and waits until the broker has it. */
  synchronized void send(String topic, String value, Map<String, String> headers) {
    if (producer == null) {
      Properties properties = new Properties();
      properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
      properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
      properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
      properties.put(ProducerConfig.ACKS_CONFIG, "all");
      producer = new KafkaProducer<>(properties);
    }
    List<Header> kafkaHeaders = new ArrayList<>();
    headers.forEach((key, headerValue) -> kafkaHeaders.add(new RecordHeader(key, headerValue.getBytes(StandardCharsets.UTF_8))));
    try {
      producer.send(new ProducerRecord<>(topic, null, null, null, value, kafkaHeaders)).get();
    } catch (ExecutionException e) {
      throw new IllegalStateException("Cannot publish to " + topic, e.getCause());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * Reads the topic from the beginning, with a consumer group of its own, until {@code count} records have been seen
   * or {@code timeout} has passed. Returns what it got: the caller checks the size.
   */
  List<Message> read(String topic, int count, Duration timeout) {
    Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID());
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    List<Message> messages = new ArrayList<>();
    Instant deadline = Instant.now().plus(timeout);
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
      consumer.subscribe(List.of(topic));
      while (messages.size() < count && Instant.now().isBefore(deadline)) {
        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
          Map<String, String> headers = new TreeMap<>();
          for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
          }
          messages.add(new Message(record.value(), headers));
        }
      }
    }
    return messages;
  }

  @Override
  public synchronized void close() {
    if (producer != null) {
      producer.close();
    }
    if (admin != null) {
      admin.close();
    }
  }
}
