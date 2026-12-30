-- Orders created from a payment provider's events. id is the provider's payment id.
CREATE TABLE orders (
  id text PRIMARY KEY,
  amount_cents bigint NOT NULL,
  status text NOT NULL,
  version bigint NOT NULL,                    -- the provider's version of this payment; only higher versions are applied
  source text NOT NULL CHECK (source IN ('webhook', 'reconcile')),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE reconcile_state (
  name text PRIMARY KEY,
  watermark_ms bigint NOT NULL               -- end of the last fully scanned window, in provider time
);
