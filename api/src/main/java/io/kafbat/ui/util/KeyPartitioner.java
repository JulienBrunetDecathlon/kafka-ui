package io.kafbat.ui.util;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;
import org.apache.kafka.common.utils.Utils;

public final class KeyPartitioner {

  public enum Algorithm {
    KAFKA,
    CRC32
  }

  private KeyPartitioner() {
  }

  public static int partition(String key, int partitionCount, Algorithm algorithm) {
    if (partitionCount <= 0) {
      throw new IllegalArgumentException("Partition count must be positive");
    }

    byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
    return switch (algorithm) {
      case KAFKA -> Utils.toPositive(Utils.murmur2(keyBytes)) % partitionCount;
      case CRC32 -> {
        CRC32 crc32 = new CRC32();
        crc32.update(keyBytes);
        yield (int) (crc32.getValue() % partitionCount);
      }
    };
  }
}
