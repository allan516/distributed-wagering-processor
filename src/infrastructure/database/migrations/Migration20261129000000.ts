import { Migration } from '@mikro-orm/migrations';

/** Initial persistence schema for the wagering processor. */
export class Migration20261129000000 extends Migration {
  override async up(): Promise<void> {
    this.addSql(`
      create table "wallets" (
        "id" uuid primary key,
        "player_id" text not null,
        "currency" varchar(3) not null,
        "balance" numeric(38, 2) not null default 0,
        "version" bigint not null default 1,
        "created_at" timestamptz not null default now(),
        "updated_at" timestamptz not null default now(),
        constraint "wallet_currency_iso_format" check ("currency" ~ '^[A-Z]{3}$'),
        constraint "wallet_balance_non_negative" check ("balance" >= 0),
        constraint "wallet_version_positive" check ("version" >= 1),
        constraint "wallet_player_currency_unique" unique ("player_id", "currency"),
        constraint "wallet_id_player_currency_unique" unique ("id", "player_id", "currency"),
        constraint "wallet_id_currency_unique" unique ("id", "currency")
      );

      create table "wager_transactions" (
        "id" uuid primary key,
        "provider_id" text null,
        "external_transaction_id" text null,
        "idempotency_key" text null,
        "payload_hash" varchar(64) null,
        "wallet_id" uuid not null,
        "player_id" text not null,
        "round_id" text null,
        "game_id" text null,
        "kind" text not null,
        "amount" numeric(38, 2) not null,
        "currency" varchar(3) not null,
        "reference_external_transaction_id" text null,
        "reference_transaction_id" uuid null,
        "status" text not null,
        "failure_code" text null,
        "retry_attempts" integer not null default 0,
        "next_retry_at" timestamptz null,
        "created_at" timestamptz not null default now(),
        "processed_at" timestamptz null,
        "response_snapshot" jsonb null,
        constraint "wager_transaction_kind_valid" check ("kind" in ('OPENING', 'BET', 'WIN', 'LOSS', 'REFUND', 'ROLLBACK')),
        constraint "wager_transaction_status_valid" check ("status" in ('PENDING', 'PENDING_REFERENCE', 'PROCESSED', 'REJECTED', 'FAILED')),
        constraint "wager_transaction_amount_non_negative" check ("amount" >= 0),
        constraint "wager_transaction_currency_iso_format" check ("currency" ~ '^[A-Z]{3}$'),
        constraint "wager_transaction_retry_non_negative" check ("retry_attempts" >= 0),
        constraint "wager_transaction_payload_hash_format" check ("payload_hash" is null or "payload_hash" ~ '^[0-9a-f]{64}$'),
        constraint "wager_transaction_response_snapshot_required" check ("kind" = 'OPENING' or "response_snapshot" is not null),
        constraint "wager_transaction_wallet_context_fk" foreign key ("wallet_id", "player_id", "currency") references "wallets" ("id", "player_id", "currency"),
        constraint "wager_transaction_reference_context_fk" foreign key ("reference_transaction_id", "provider_id", "reference_external_transaction_id", "player_id", "wallet_id", "currency", "round_id") references "wager_transactions" ("id", "provider_id", "external_transaction_id", "player_id", "wallet_id", "currency", "round_id"),
        constraint "wager_transaction_reference_not_self" check ("reference_transaction_id" is null or "reference_transaction_id" <> "id"),
        constraint "wager_transaction_external_identity_check" check (
          ("kind" = 'OPENING' and "provider_id" is null and "external_transaction_id" is null and "idempotency_key" is null and "payload_hash" is null and "round_id" is null and "game_id" is null and "amount" > 0)
          or
          ("kind" <> 'OPENING' and "provider_id" is not null and length("provider_id") > 0 and "external_transaction_id" is not null and length("external_transaction_id") > 0 and "idempotency_key" is not null and length("idempotency_key") > 0 and "payload_hash" is not null and "round_id" is not null and "game_id" is not null)
        ),
        constraint "wager_transaction_reference_kind_check" check (
          ("kind" in ('REFUND', 'ROLLBACK') and "reference_external_transaction_id" is not null)
          or "kind" not in ('REFUND', 'ROLLBACK')
        ),
        constraint "wager_transaction_opening_processed_check" check ("kind" <> 'OPENING' or "status" = 'PROCESSED'),
        constraint "wager_transaction_id_provider_external_unique" unique ("id", "provider_id", "external_transaction_id", "player_id", "wallet_id", "currency", "round_id"),
        constraint "wager_transaction_id_wallet_currency_unique" unique ("id", "wallet_id", "currency")
      );

      create unique index "wager_transaction_provider_external_unique"
        on "wager_transactions" ("provider_id", "external_transaction_id")
        where "provider_id" is not null and "external_transaction_id" is not null;
      create unique index "wager_transaction_idempotency_key_unique"
        on "wager_transactions" ("idempotency_key")
        where "idempotency_key" is not null;
      create unique index "wager_transaction_single_opening_per_wallet"
        on "wager_transactions" ("wallet_id") where "kind" = 'OPENING';
      create unique index "wager_transaction_reversal_once_per_type"
        on "wager_transactions" ("reference_transaction_id", "kind")
        where "reference_transaction_id" is not null and "kind" in ('REFUND', 'ROLLBACK');
      create index "wager_transaction_pending_reference_idx"
        on "wager_transactions" ("next_retry_at", "created_at")
        where "status" = 'PENDING_REFERENCE';
      create index "wager_transaction_wallet_history_idx"
        on "wager_transactions" ("wallet_id", "created_at", "id");

      create table "wallet_ledger_entries" (
        "id" uuid primary key,
        "wallet_id" uuid not null,
        "transaction_id" uuid not null,
        "direction" text not null,
        "amount" numeric(38, 2) not null,
        "currency" varchar(3) not null,
        "balance_before" numeric(38, 2) not null,
        "balance_after" numeric(38, 2) not null,
        "created_at" timestamptz not null default now(),
        constraint "ledger_direction_valid" check ("direction" in ('CREDIT', 'DEBIT')),
        constraint "ledger_amount_non_negative" check ("amount" >= 0),
        constraint "ledger_balances_non_negative" check ("balance_before" >= 0 and "balance_after" >= 0),
        constraint "ledger_currency_iso_format" check ("currency" ~ '^[A-Z]{3}$'),
        constraint "ledger_arithmetic_valid" check (
          ("direction" = 'CREDIT' and "balance_after" = "balance_before" + "amount")
          or ("direction" = 'DEBIT' and "balance_after" = "balance_before" - "amount")
        ),
        constraint "ledger_wallet_currency_fk" foreign key ("wallet_id", "currency") references "wallets" ("id", "currency"),
        constraint "ledger_transaction_wallet_currency_fk" foreign key ("transaction_id", "wallet_id", "currency") references "wager_transactions" ("id", "wallet_id", "currency"),
        constraint "ledger_transaction_wallet_unique" unique ("wallet_id", "transaction_id")
      );
      create index "wallet_ledger_cursor_idx" on "wallet_ledger_entries" ("wallet_id", "created_at", "id");

      create table "inbox_messages" (
        "consumer_name" text not null,
        "message_id" text not null,
        "payload_hash" varchar(64) not null,
        "received_at" timestamptz not null default now(),
        "processed_at" timestamptz null,
        "transaction_id" uuid null references "wager_transactions" ("id"),
        constraint "inbox_payload_hash_format" check ("payload_hash" ~ '^[0-9a-f]{64}$'),
        constraint "inbox_identity_pk" primary key ("consumer_name", "message_id")
      );

      create table "outbox_messages" (
        "id" uuid primary key,
        "aggregate_id" uuid not null references "wallets" ("id"),
        "event_type" text not null,
        "event_version" integer not null,
        "payload" jsonb not null,
        "occurred_at" timestamptz not null,
        "created_at" timestamptz not null default now(),
        "attempts" integer not null default 0,
        "next_attempt_at" timestamptz not null default now(),
        "published_at" timestamptz null,
        "lease_token" uuid null,
        "lease_until" timestamptz null,
        constraint "outbox_event_type_nonempty" check (length("event_type") > 0),
        constraint "outbox_event_version_positive" check ("event_version" > 0),
        constraint "outbox_attempts_non_negative" check ("attempts" >= 0),
        constraint "outbox_lease_pair_check" check (("lease_token" is null) = ("lease_until" is null))
      );
      create index "outbox_pending_idx" on "outbox_messages" ("next_attempt_at", "created_at", "id")
        where "published_at" is null;
      create index "outbox_expired_lease_idx" on "outbox_messages" ("lease_until")
        where "published_at" is null and "lease_until" is not null;

      create function "protect_wallet_version"() returns trigger language plpgsql as $$
      begin
        if tg_op = 'INSERT' then
          if new."version" <> 1 then
            raise exception 'wallet version must start at 1' using errcode = '23514';
          end if;
        elsif new."balance" is distinct from old."balance" then
          if new."version" <> old."version" + 1 then
            raise exception 'wallet version must increment exactly when balance changes' using errcode = '23514';
          end if;
        elsif new."version" <> old."version" then
          raise exception 'wallet version may change only when balance changes' using errcode = '23514';
        end if;
        return new;
      end;
      $$;
      create trigger "wallet_version_guard" before insert or update on "wallets"
        for each row execute function "protect_wallet_version"();

      create function "reject_ledger_mutation"() returns trigger language plpgsql as $$
      begin
        raise exception 'wallet ledger entries are immutable' using errcode = '55000';
      end;
      $$;
      create trigger "wallet_ledger_immutable" before update or delete on "wallet_ledger_entries"
        for each row execute function "reject_ledger_mutation"();

      create function "protect_wager_transaction_update"() returns trigger language plpgsql as $$
      begin
        if old."status" in ('PROCESSED', 'REJECTED', 'FAILED') then
          raise exception 'terminal wager transactions are immutable' using errcode = '55000';
        end if;
        if (new."id", new."provider_id", new."external_transaction_id", new."idempotency_key", new."payload_hash", new."wallet_id", new."player_id", new."round_id", new."game_id", new."kind", new."amount", new."currency", new."reference_external_transaction_id", new."created_at")
          is distinct from
           (old."id", old."provider_id", old."external_transaction_id", old."idempotency_key", old."payload_hash", old."wallet_id", old."player_id", old."round_id", old."game_id", old."kind", old."amount", old."currency", old."reference_external_transaction_id", old."created_at") then
          raise exception 'wager transaction request fields are immutable' using errcode = '55000';
        end if;
        if old."status" = 'PENDING' and new."status" not in ('PENDING', 'PENDING_REFERENCE', 'PROCESSED', 'REJECTED', 'FAILED') then
          raise exception 'invalid wager transaction status transition' using errcode = '23514';
        end if;
        if old."status" = 'PENDING_REFERENCE' and new."status" not in ('PENDING_REFERENCE', 'PENDING', 'PROCESSED', 'REJECTED', 'FAILED') then
          raise exception 'invalid wager transaction status transition' using errcode = '23514';
        end if;
        if old."reference_transaction_id" is not null and new."reference_transaction_id" is distinct from old."reference_transaction_id" then
          raise exception 'resolved wager transaction reference is immutable' using errcode = '55000';
        end if;
        if old."response_snapshot" is not null and new."response_snapshot" is distinct from old."response_snapshot" then
          raise exception 'wager transaction response snapshot is immutable' using errcode = '55000';
        end if;
        return new;
      end;
      $$;
      create trigger "wager_transaction_update_guard" before update on "wager_transactions"
        for each row execute function "protect_wager_transaction_update"();

      create function "assert_wallet_ledger_balance"(target_wallet_id uuid) returns void language plpgsql as $$
      declare
        stored_balance numeric(38, 2);
        ledger_balance numeric;
      begin
        select "balance" into stored_balance from "wallets" where "id" = target_wallet_id;
        if not found then
          return;
        end if;
        select coalesce(sum(case "direction" when 'CREDIT' then "amount" else -"amount" end), 0)
          into ledger_balance
          from "wallet_ledger_entries"
          where "wallet_id" = target_wallet_id;
        if stored_balance <> ledger_balance then
          raise exception 'wallet balance does not equal ledger balance for wallet %', target_wallet_id using errcode = '23514';
        end if;
      end;
      $$;
      create function "check_wallet_ledger_from_wallet"() returns trigger language plpgsql as $$
      begin
        perform "assert_wallet_ledger_balance"(new."id");
        return null;
      end;
      $$;
      create constraint trigger "wallet_ledger_balance_from_wallet"
        after insert or update on "wallets" deferrable initially deferred
        for each row execute function "check_wallet_ledger_from_wallet"();
      create function "check_wallet_ledger_from_entry"() returns trigger language plpgsql as $$
      begin
        perform "assert_wallet_ledger_balance"(new."wallet_id");
        return null;
      end;
      $$;
      create constraint trigger "wallet_ledger_balance_from_entry"
        after insert on "wallet_ledger_entries" deferrable initially deferred
        for each row execute function "check_wallet_ledger_from_entry"();
    `);
  }

  override async down(): Promise<void> {
    this.addSql(`
      drop table if exists "outbox_messages";
      drop table if exists "inbox_messages";
      drop table if exists "wallet_ledger_entries";
      drop table if exists "wager_transactions";
      drop table if exists "wallets";
      drop function if exists "check_wallet_ledger_from_entry"();
      drop function if exists "check_wallet_ledger_from_wallet"();
      drop function if exists "assert_wallet_ledger_balance"(uuid);
      drop function if exists "protect_wager_transaction_update"();
      drop function if exists "reject_ledger_mutation"();
      drop function if exists "protect_wallet_version"();
    `);
  }
}
