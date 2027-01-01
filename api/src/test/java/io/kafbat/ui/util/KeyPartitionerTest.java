package io.kafbat.ui.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;

class KeyPartitionerTest {

  @Test
  void crc32MatchesLibrdkafkaPartitionForUtf8Key() {
    assertThat(KeyPartitioner.partition(
        "c0163107-4f9d-4540-9e56-55ad8d709b4f",
        3,
        KeyPartitioner.Algorithm.CRC32
    )).isEqualTo(2);
  }

  @Test
  void kafkaAlgorithmMatchesKafkaDefaultPartitioner() {
    String key = "c0163107-4f9d-4540-9e56-55ad8d709b4f";
    int expected = Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % 3;

    assertThat(KeyPartitioner.partition(key, 3, KeyPartitioner.Algorithm.KAFKA))
        .isEqualTo(expected);
  }

  @Test
  void rejectsTopicsWithoutPartitions() {
    assertThatThrownBy(() -> KeyPartitioner.partition("key", 0, KeyPartitioner.Algorithm.KAFKA))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
