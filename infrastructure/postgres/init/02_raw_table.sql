-- 1. Enable the extension providing the function
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 2. Create the table using the function as a default
create table if not exists raw.events(
    event_id UUID DEFAULT gen_random_uuid(),
    event_type text not null,
    data jsonb not null,
    ingestion_time timestamptz DEFAULT NOW(),
    source text,
    batch_id uuid
);