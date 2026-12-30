package io.hookforge.server;

import java.time.YearMonth;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Attempt history is partitioned by month. Old history is removed by dropping a partition, which is cheap
 * and leaves no dead tuples. Create a month's partition before attempts for it arrive; otherwise they land in
 * attempt_default and creating that month later fails until they are moved.
 */
public final class Partitions {
  private Partitions() {}

  static String name(YearMonth m) {
    return String.format("attempt_y%04dm%02d", m.getYear(), m.getMonthValue());
  }

  public static void ensureMonth(JdbcClient jdbc, YearMonth m) {
    // The name and dates come from YearMonth, never from user input.
    jdbc.sql("CREATE TABLE IF NOT EXISTS " + name(m) + " PARTITION OF attempt FOR VALUES FROM ('" + m.atDay(1) + "') TO ('" + m.plusMonths(1).atDay(1) + "')").update();
  }

  /** Creates the partitions for the month of "now" and the next one. */
  public static void ensureCurrentAndNext(JdbcClient jdbc, YearMonth now) {
    ensureMonth(jdbc, now);
    ensureMonth(jdbc, now.plusMonths(1));
  }

  /** Drops monthly partitions that end on or before the start of cutoff. Returns the dropped table names. */
  public static List<String> dropBefore(JdbcClient jdbc, YearMonth cutoff) {
    List<String> names = jdbc.sql("""
        SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname = 'attempt' AND c.relname ~ '^attempt_y[0-9]{4}m[0-9]{2}$' ORDER BY c.relname
        """).query(String.class).list();
    List<String> dropped = new ArrayList<>();
    for (String n : names) {
      YearMonth m = YearMonth.of(Integer.parseInt(n.substring(9, 13)), Integer.parseInt(n.substring(14, 16)));
      if (m.isBefore(cutoff)) {
        jdbc.sql("DROP TABLE " + n).update();
        dropped.add(n);
      }
    }
    return dropped;
  }
}
