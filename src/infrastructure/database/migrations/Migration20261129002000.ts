import { Migration } from '@mikro-orm/migrations';

/** Adds a stable ledger sequence and database-enforced balance-chain continuity. */
export class Migration20261129002000 extends Migration {
  override async up(): Promise<void> {
    this.addSql(`
      alter table "wallet_ledger_entries" add column "entry_sequence" bigint;
      alter table "wallet_ledger_entries" disable trigger "wallet_ledger_immutable";
      do $$
      declare
        wallet_row record;
        entry_row record;
        stack_row record;
        path_row record;
        current_balance numeric(38, 2);
        first_balance numeric(38, 2);
        final_balance numeric(38, 2);
        next_sequence bigint;
        remaining_entries bigint;
        popped_edges bigint;
      begin
        create temporary table "migration_wallet_vertex_stack" (
          "position" bigint primary key, "balance" numeric(38, 2) not null
        ) on commit drop;
        create temporary table "migration_wallet_edge_stack" (
          "position" bigint primary key, "entry_id" uuid not null
        ) on commit drop;
        create temporary table "migration_wallet_reversed_trail" (
          "position" bigint primary key, "entry_id" uuid not null
        ) on commit drop;

        for wallet_row in select "id", "balance" from "wallets" order by "id" loop
          next_sequence := 0;
          select count(*) into remaining_entries from "wallet_ledger_entries" where "wallet_id" = wallet_row."id";
          popped_edges := 0;
          truncate "migration_wallet_vertex_stack", "migration_wallet_edge_stack", "migration_wallet_reversed_trail";
          insert into "migration_wallet_vertex_stack" ("position", "balance") values (1, 0);

          -- Hierholzer's walk reconstructs an Euler trail through balance values:
          -- each ledger row is an edge from balance_before to balance_after.
          -- This handles legitimate branching/cycles without using timestamps
          -- recorded before the per-Wallet lock to guess financial order.
          loop
            select "position", "balance" into stack_row
              from "migration_wallet_vertex_stack" order by "position" desc limit 1;
            current_balance := stack_row."balance";
            select "id", "balance_before", "balance_after" into entry_row
            from "wallet_ledger_entries"
            where "wallet_id" = wallet_row."id" and "entry_sequence" is null
              and "balance_before" = current_balance
            order by ("balance_after" = "balance_before") desc, "created_at", "id"
            limit 1 for update;

            if found then
              update "wallet_ledger_entries" set "entry_sequence" = -1 where "id" = entry_row."id";
              insert into "migration_wallet_edge_stack" ("position", "entry_id")
                values (stack_row."position", entry_row."id");
              insert into "migration_wallet_vertex_stack" ("position", "balance")
                values (stack_row."position" + 1, entry_row."balance_after");
            elsif stack_row."position" > 1 then
              select "entry_id" into entry_row
                from "migration_wallet_edge_stack" where "position" = stack_row."position" - 1;
              popped_edges := popped_edges + 1;
              insert into "migration_wallet_reversed_trail" ("position", "entry_id")
                values (popped_edges, entry_row."entry_id");
              delete from "migration_wallet_edge_stack" where "position" = stack_row."position" - 1;
              delete from "migration_wallet_vertex_stack" where "position" = stack_row."position";
            else
              exit;
            end if;
          end loop;

          if popped_edges <> remaining_entries then
            raise exception 'cannot reconstruct complete wallet ledger trail for wallet % (% of % entries)',
              wallet_row."id", popped_edges, remaining_entries using errcode = '23514';
          end if;

          for path_row in
            select "entry_id", row_number() over (order by "position" desc) as "sequence_number"
              from "migration_wallet_reversed_trail"
          loop
            update "wallet_ledger_entries" set "entry_sequence" = path_row."sequence_number"
              where "id" = path_row."entry_id";
            next_sequence := path_row."sequence_number";
          end loop;

          if next_sequence = 0 then
            first_balance := 0;
            final_balance := 0;
          else
            select "balance_before" into first_balance from "wallet_ledger_entries"
              where "wallet_id" = wallet_row."id" and "entry_sequence" = 1;
            select "balance_after" into final_balance from "wallet_ledger_entries"
              where "wallet_id" = wallet_row."id" and "entry_sequence" = next_sequence;
          end if;

          if first_balance <> 0 or final_balance <> wallet_row."balance" then
            raise exception 'wallet balance does not match reconstructed ledger for wallet % (first %, final %, stored %)',
              wallet_row."id", first_balance, final_balance, wallet_row."balance"
              using errcode = '23514';
          end if;
        end loop;
      end;
      $$;
      alter table "wallet_ledger_entries" alter column "entry_sequence" set not null;
      create sequence "wallet_ledger_entry_sequence_seq";
      select setval('"wallet_ledger_entry_sequence_seq"',
        coalesce((select max("entry_sequence") from "wallet_ledger_entries"), 0) + 1, false);
      alter sequence "wallet_ledger_entry_sequence_seq" owned by "wallet_ledger_entries"."entry_sequence";
      alter table "wallet_ledger_entries" alter column "entry_sequence"
        set default nextval('"wallet_ledger_entry_sequence_seq"');
      alter table "wallet_ledger_entries" enable trigger "wallet_ledger_immutable";
      create unique index "wallet_ledger_wallet_sequence_unique"
        on "wallet_ledger_entries" ("wallet_id", "entry_sequence");
      create index "wallet_ledger_cursor_sequence_idx"
        on "wallet_ledger_entries" ("wallet_id", "entry_sequence" desc);

      create or replace function "assert_wallet_ledger_balance"(target_wallet_id uuid) returns void language plpgsql as $$
      declare
        stored_balance numeric(38, 2);
        ledger_balance numeric;
        broken_chain boolean;
      begin
        select "balance" into stored_balance from "wallets" where "id" = target_wallet_id;
        if not found then
          return;
        end if;

        with ordered_entries as (
          select "balance_before", "balance_after",
                 lag("balance_after") over (order by "entry_sequence") as previous_balance
          from "wallet_ledger_entries"
          where "wallet_id" = target_wallet_id
        )
        select coalesce(bool_or(
          case when "previous_balance" is null then "balance_before" <> 0
               else "balance_before" <> "previous_balance" end
        ), false) into broken_chain from ordered_entries;

        if broken_chain then
          raise exception 'wallet ledger balance chain is discontinuous for wallet %', target_wallet_id using errcode = '23514';
        end if;

        select "balance_after" into ledger_balance
          from "wallet_ledger_entries" where "wallet_id" = target_wallet_id
          order by "entry_sequence" desc limit 1;
        if not found then ledger_balance := 0; end if;

        if stored_balance <> ledger_balance then
          raise exception 'wallet balance does not equal final ledger balance for wallet %', target_wallet_id using errcode = '23514';
        end if;
      end;
      $$;
    `);
  }

  override async down(): Promise<void> {
    this.addSql(`
      create or replace function "assert_wallet_ledger_balance"(target_wallet_id uuid) returns void language plpgsql as $$
      declare
        stored_balance numeric(38, 2);
        ledger_balance numeric;
      begin
        select "balance" into stored_balance from "wallets" where "id" = target_wallet_id;
        if not found then return; end if;
        select coalesce(sum(case "direction" when 'CREDIT' then "amount" else -"amount" end), 0)
          into ledger_balance from "wallet_ledger_entries" where "wallet_id" = target_wallet_id;
        if stored_balance <> ledger_balance then
          raise exception 'wallet balance does not equal ledger balance for wallet %', target_wallet_id using errcode = '23514';
        end if;
      end;
      $$;
      drop index if exists "wallet_ledger_cursor_sequence_idx";
      drop index if exists "wallet_ledger_wallet_sequence_unique";
      alter table "wallet_ledger_entries" drop column "entry_sequence";
      drop sequence if exists "wallet_ledger_entry_sequence_seq";
    `);
  }
}
