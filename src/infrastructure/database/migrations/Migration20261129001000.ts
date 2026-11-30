import { Migration } from '@mikro-orm/migrations';

/** Allows an idempotency claim to be completed within its owning SQL transaction. */
export class Migration20261129001000 extends Migration {
  override async up(): Promise<void> {
    this.addSql(`
      alter table "wager_transactions"
        drop constraint "wager_transaction_response_snapshot_required";

      create function "require_wager_response_snapshot"() returns trigger language plpgsql as $$
      declare
        transaction_kind text;
        transaction_response jsonb;
      begin
        select "kind", "response_snapshot"
          into transaction_kind, transaction_response
          from "wager_transactions"
          where "id" = new."id";
        if not found then
          return null;
        end if;
        if transaction_kind <> 'OPENING' and transaction_response is null then
          raise exception 'external wager transaction requires a response snapshot before commit' using errcode = '23514';
        end if;
        return null;
      end;
      $$;

      create constraint trigger "wager_response_snapshot_required"
        after insert or update on "wager_transactions"
        deferrable initially deferred
        for each row execute function "require_wager_response_snapshot"();
    `);
  }

  override async down(): Promise<void> {
    this.addSql(`
      drop trigger if exists "wager_response_snapshot_required" on "wager_transactions";
      drop function if exists "require_wager_response_snapshot"();
      alter table "wager_transactions"
        add constraint "wager_transaction_response_snapshot_required"
        check ("kind" = 'OPENING' or "response_snapshot" is not null);
    `);
  }
}
