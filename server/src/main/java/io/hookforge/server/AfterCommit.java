package io.hookforge.server;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Runs an update of in-memory state only if the surrounding database transaction commits. */
final class AfterCommit {
  private AfterCommit() {}

  static void run(Runnable update) {
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
      @Override
      public void afterCommit() {
        update.run();
      }
    });
  }
}
