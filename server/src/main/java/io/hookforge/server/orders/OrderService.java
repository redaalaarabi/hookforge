package io.hookforge.server.orders;

import io.hookforge.server.Event;
import io.hookforge.server.Outbox;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** Applies provider payments to local orders and writes the outbox event in the same transaction. */
public final class OrderService {
  private final JdbcClient jdbc;
  private final TransactionTemplate tx;

  public OrderService(JdbcClient jdbc, TransactionTemplate tx) {
    this.jdbc = jdbc;
    this.tx = tx;
  }

  /** Returns true if the order changed. A payment with a version not higher than the stored one is ignored. */
  public boolean apply(Payment p, String source) {
    Boolean changed = tx.execute(s -> {
      int n = jdbc.sql("""
          INSERT INTO orders (id, amount_cents, status, version, source) VALUES (?, ?, ?, ?, ?)
          ON CONFLICT (id) DO UPDATE SET amount_cents = EXCLUDED.amount_cents, status = EXCLUDED.status,
            version = EXCLUDED.version, source = EXCLUDED.source, updated_at = now()
          WHERE orders.version < EXCLUDED.version
          """).params(p.id(), p.amountCents(), p.status(), p.version(), source).update();
      if (n == 0) return false;
      String json = "{\"id\":\"" + p.id() + "\",\"amount_cents\":" + p.amountCents() + ",\"status\":\"" + p.status() + "\",\"source\":\"" + source + "\"}";
      Outbox.append(jdbc, new Event("order_" + p.id() + "_v" + p.version(), "order.updated", p.id(), p.version(), json));
      return true;
    });
    return Boolean.TRUE.equals(changed);
  }
}
