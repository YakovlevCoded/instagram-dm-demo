create table fact_outbox (
  seq bigint generated always as identity primary key,
  event_id uuid not null unique default gen_random_uuid(),
  effect uuid not null unique references effects,
  run uuid not null,
  step text not null,
  published_at timestamptz
);
create index unsent_facts on fact_outbox(seq) where published_at is null;

create function emit_acceptance() returns trigger language plpgsql as $$
begin
  insert into fact_outbox(effect,run,step) values(new.id,new.run,new.step);
  return new;
end
$$;

create trigger accepted_fact after update of state on effects
  for each row when (new.state='accepted' and old.state<>'accepted')
  execute function emit_acceptance();

create table report_steps (
  event_id uuid primary key,
  step text not null
);
create table kafka_rejections (
  topic text not null,
  partition_id integer not null,
  source_offset bigint not null,
  primary key(topic,partition_id,source_offset)
);
