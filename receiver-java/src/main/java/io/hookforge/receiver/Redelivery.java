package io.hookforge.receiver;

import java.util.List;

/** Asks the sender to send some sequence numbers again. */
public interface Redelivery {
  void request(String lane, List<Range> ranges) throws Exception;
}
