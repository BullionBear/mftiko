-- The control plane's store (PROTOCOL §3, E25-D001-E25-D009, #611). It takes the place of etcd: one row per key, one
-- revision per change, one lease per instance.
--
-- Nothing outside this file touches the tables. Agents and the controller have no grant on them, only the functions,
-- which run as the owner and check the caller (cp.demand_access). The functions know nothing of what the keys mean.
--
-- Every write takes the row of cp.meta first and holds it until it commits, so revisions are committed in order and a
-- reader that asks for "after revision N" misses nothing. A sequence would not do: a transaction that drew a lower
-- number can commit later (E25-D005). Each write is one statement, so the row is never held across a round trip.

CREATE SCHEMA cp;

CREATE TABLE cp.meta (
    one       BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
    id        UUID   NOT NULL DEFAULT gen_random_uuid(), -- another id: another history, list again (E25-D011)
    rev       BIGINT NOT NULL DEFAULT 1,
    compacted BIGINT NOT NULL DEFAULT 0                  -- deletions up to here are forgotten
) WITH (fillfactor = 50);
INSERT INTO cp.meta DEFAULT VALUES;

CREATE TABLE cp.kv (
    key        TEXT COLLATE "C" PRIMARY KEY, -- "C": prefixes are ranges of bytes
    value      BYTEA  NOT NULL,
    create_rev BIGINT NOT NULL,
    mod_rev    BIGINT NOT NULL,
    version    BIGINT NOT NULL,
    deleted_at TIMESTAMPTZ -- a deleted key stays for an hour, so that readers hear of it (E25-D006)
);
CREATE INDEX kv_mod_rev ON cp.kv (mod_rev);
CREATE INDEX kv_deleted_at ON cp.kv (deleted_at) WHERE deleted_at IS NOT NULL;

CREATE TABLE cp.lease (
    inst       TEXT PRIMARY KEY,
    epoch      BIGINT NOT NULL, -- only goes up; the row is never deleted
    holder     TEXT,            -- the random token of the process that leads; NULL when nobody does
    who        TEXT NOT NULL DEFAULT '', -- the same process, for people
    record     TEXT NOT NULL DEFAULT '', -- the key that goes when the holder does (the AgentRecord)
    expires_at TIMESTAMPTZ,
    CHECK ((holder IS NULL) = (expires_at IS NULL))
);

-- What each role may read, and read and write, from the deployment's instance list (E25-D009). range_end is '' for a
-- single key, else the first key past the range.
CREATE TABLE cp.perm (
    role      TEXT NOT NULL,
    key       TEXT COLLATE "C" NOT NULL,
    range_end TEXT COLLATE "C" NOT NULL DEFAULT '',
    write     BOOLEAN NOT NULL,
    PRIMARY KEY (role, key, range_end, write)
);

-- SQLSTATEs of this file:
--   CP001  the caller's epoch is not the lease's: someone took over, or the lease ran out
--   42501  the role may not do this
--   25001  not in READ COMMITTED

-- owns: the caller is the owner of cp (the API server, the operator), whom the functions do not check. current_user is
-- the owner inside a SECURITY DEFINER function; session_user is who logged in, whatever SET ROLE said since.
CREATE FUNCTION cp.owns() RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT session_user = current_user OR pg_has_role(session_user, current_user, 'MEMBER')
$$;

CREATE FUNCTION cp.demand_access(p_key text, p_end text, p_write boolean) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF cp.owns() THEN
        RETURN;
    END IF;
    IF EXISTS (
        SELECT FROM cp.perm p
        WHERE p.role = session_user AND (p.write OR NOT p_write)
          AND CASE WHEN p.range_end = '' THEN p.key = p_key AND p_end = ''
                   ELSE p.key <= p_key AND p_key < p.range_end AND p_end <= p.range_end END
    ) THEN
        RETURN;
    END IF;
    RAISE insufficient_privilege USING MESSAGE = format('%s may not %s %s', session_user,
        CASE WHEN p_write THEN 'write' ELSE 'read' END,
        CASE WHEN p_end = '' THEN p_key ELSE format('[%s, %s)', p_key, p_end) END);
END $$;

-- demand_self: an agent acts only for the instance it is named after.
CREATE FUNCTION cp.demand_self(p_inst text) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_inst IS DISTINCT FROM session_user AND NOT cp.owns() THEN
        RAISE insufficient_privilege USING MESSAGE = format('%s may not act for %s', session_user, coalesce(p_inst, 'nobody'));
    END IF;
END $$;

-- lock takes the row that puts writers in line and returns the current revision. What the caller reads after it is what
-- the previous writer committed, which only READ COMMITTED shows.
CREATE FUNCTION cp.lock() RETURNS bigint
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rev bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE active_sql_transaction USING MESSAGE = 'the control plane is written in READ COMMITTED only';
    END IF;
    SELECT m.rev INTO STRICT v_rev FROM cp.meta m FOR UPDATE;
    RETURN v_rev;
END $$;

-- bump publishes p_rev. The caller holds the lock and has written its rows with it.
CREATE FUNCTION cp.bump(p_rev bigint) RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    UPDATE cp.meta SET rev = p_rev;
    SELECT pg_notify('mftiko_cp', '');
$$;

-- upto is the end of the range [p_key, p_end), or of p_key alone when p_end is '': no text sorts between a key and the
-- same with a \x01 after it. One form for both, so that the primary key serves both.
CREATE FUNCTION cp.upto(p_key text, p_end text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN p_end = '' THEN p_key || chr(1) ELSE p_end END $$;

-- erase deletes a key, or the keys in [p_key, p_end), at p_rev, and returns how many there were. Under the lock.
CREATE FUNCTION cp.erase(p_key text, p_end text, p_rev bigint) RETURNS bigint
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_n bigint;
BEGIN
    UPDATE cp.kv k SET value = '', mod_rev = p_rev, version = 0, deleted_at = clock_timestamp()
    WHERE k.deleted_at IS NULL AND k.key >= p_key AND k.key < cp.upto(p_key, p_end);
    GET DIAGNOSTICS v_n = ROW_COUNT;
    RETURN v_n;
END $$;

-- txn is If(compares) Then(ops) Else(ops), as one statement.
--
-- p_inst and p_epoch fence it: the lease of p_inst must be held, at that epoch. The API server passes NULL: it does not
-- campaign, and its compares are what keep its replicas apart (W10).
--
-- Compares: c_target is create, mod, version or value; c_op is =, <>, < or >. c_num is compared with the first three,
-- which are 0 for a key that is not there; c_val with the value, which no compare matches then.
-- Ops: o_then says which branch; o_kind is put, delete or get; o_end is '' for one key.
--
-- One row per key a get returned, with r_op the op's place counted from 1, then one with r_op 0: whether the compares
-- held, and the revision. A txn that changes nothing leaves the revision as it was.
CREATE FUNCTION cp.txn(
    p_inst text, p_epoch bigint,
    c_key text[], c_target text[], c_op text[], c_num bigint[], c_val bytea[],
    o_then boolean[], o_kind text[], o_key text[], o_end text[], o_val bytea[]
) RETURNS TABLE (r_op int, r_ok boolean, r_rev bigint, r_key text, r_value bytea, r_create_rev bigint, r_mod_rev bigint, r_version bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rev     bigint;
    v_changed boolean := false;
    v_ok      boolean := true;
    v_epoch   bigint;
    v_holder  text;
    v_kv      cp.kv;
    v_num     bigint;
    v_n       bigint;
BEGIN
    IF NOT cp.owns() THEN
        PERFORM cp.demand_self(p_inst);
        FOR i IN 1 .. coalesce(cardinality(c_key), 0) LOOP
            PERFORM cp.demand_access(c_key[i], '', false);
        END LOOP;
        FOR i IN 1 .. coalesce(cardinality(o_kind), 0) LOOP
            PERFORM cp.demand_access(o_key[i], o_end[i], o_kind[i] <> 'get');
        END LOOP;
    END IF;

    v_rev := cp.lock();
    IF p_inst IS NOT NULL THEN
        SELECT l.epoch, l.holder INTO v_epoch, v_holder FROM cp.lease l WHERE l.inst = p_inst;
        IF v_holder IS NULL OR v_epoch IS DISTINCT FROM p_epoch THEN
            RAISE EXCEPTION USING ERRCODE = 'CP001', MESSAGE = format('the lease of %s is at epoch %s%s, not held at %s',
                p_inst, coalesce(v_epoch, 0), CASE WHEN v_holder IS NULL THEN ', held by nobody' ELSE '' END, p_epoch);
        END IF;
    END IF;

    FOR i IN 1 .. coalesce(cardinality(c_key), 0) LOOP
        SELECT k.* INTO v_kv FROM cp.kv k WHERE k.key = c_key[i] AND k.deleted_at IS NULL;
        IF c_target[i] = 'value' THEN
            v_ok := v_ok AND coalesce(CASE c_op[i]
                WHEN '=' THEN v_kv.value = c_val[i] WHEN '<>' THEN v_kv.value <> c_val[i]
                WHEN '<' THEN v_kv.value < c_val[i] WHEN '>' THEN v_kv.value > c_val[i] END, false);
        ELSE
            v_num := coalesce(CASE c_target[i]
                WHEN 'create' THEN v_kv.create_rev WHEN 'mod' THEN v_kv.mod_rev WHEN 'version' THEN v_kv.version END, 0);
            v_ok := v_ok AND CASE c_op[i]
                WHEN '=' THEN v_num = c_num[i] WHEN '<>' THEN v_num <> c_num[i]
                WHEN '<' THEN v_num < c_num[i] WHEN '>' THEN v_num > c_num[i] END;
        END IF;
        IF v_ok IS NULL THEN
            RAISE invalid_parameter_value USING MESSAGE = format('compare %s is malformed', i);
        END IF;
    END LOOP;

    FOR i IN 1 .. coalesce(cardinality(o_kind), 0) LOOP
        CONTINUE WHEN o_then[i] IS DISTINCT FROM v_ok;
        CASE o_kind[i]
        WHEN 'put' THEN
            INSERT INTO cp.kv AS k (key, value, create_rev, mod_rev, version)
            VALUES (o_key[i], coalesce(o_val[i], ''), v_rev + 1, v_rev + 1, 1)
            ON CONFLICT (key) DO UPDATE SET
                value      = excluded.value,
                create_rev = CASE WHEN k.deleted_at IS NULL THEN k.create_rev ELSE excluded.create_rev END,
                mod_rev    = excluded.mod_rev,
                version    = CASE WHEN k.deleted_at IS NULL THEN k.version ELSE 0 END + 1,
                deleted_at = NULL;
            v_changed := true;
        WHEN 'delete' THEN
            v_n := cp.erase(o_key[i], o_end[i], v_rev + 1);
            v_changed := v_changed OR v_n > 0;
        WHEN 'get' THEN
            RETURN QUERY
                SELECT i, v_ok, v_rev, k.key, k.value, k.create_rev, k.mod_rev, k.version FROM cp.kv k
                WHERE k.deleted_at IS NULL AND k.key >= o_key[i] AND k.key < cp.upto(o_key[i], o_end[i])
                ORDER BY k.key;
        END CASE;
    END LOOP;

    IF v_changed THEN
        v_rev := v_rev + 1;
        PERFORM cp.bump(v_rev);
    END IF;
    RETURN QUERY SELECT 0, v_ok, v_rev, NULL::text, NULL::bytea, 0::bigint, 0::bigint, 0::bigint;
END $$;

-- read returns the keys in [p_key, p_end), or p_key alone when p_end is '', that changed after revision p_since, the
-- deleted ones included. p_since 0 is a list: what is there now. At least one row comes back, with r_key NULL when there
-- is nothing to say: the store's id, its revision, and the one up to which deletions are forgotten. A reader at an
-- older revision than that, or that meets another id, must list again; r_rev is what the copy is then current as of.
--
-- Leases that ran out are cleared first, so what a reader sees of an AgentRecord is at most one read late (E25-D008).
CREATE FUNCTION cp.read(p_key text, p_end text, p_since bigint)
RETURNS TABLE (r_id uuid, r_rev bigint, r_compacted bigint, r_key text, r_value bytea, r_create_rev bigint, r_mod_rev bigint, r_version bigint, r_deleted boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM cp.demand_access(p_key, p_end, false);
    PERFORM cp.expire();
    IF p_since = 0 THEN
        RETURN QUERY
            SELECT m.id, m.rev, m.compacted, k.key, k.value, k.create_rev, k.mod_rev, k.version, false
            FROM cp.meta m LEFT JOIN cp.kv k ON k.deleted_at IS NULL
                AND k.key >= p_key AND k.key < cp.upto(p_key, p_end);
    ELSE
        RETURN QUERY
            SELECT m.id, m.rev, m.compacted, k.key, k.value, k.create_rev, k.mod_rev, k.version, k.deleted_at IS NOT NULL
            FROM cp.meta m LEFT JOIN cp.kv k ON k.mod_rev > p_since
                AND k.key >= p_key AND k.key < cp.upto(p_key, p_end);
    END IF;
END $$;

-- expire clears the leases that ran out, with their records, and forgets deletions older than an hour. Any reader does
-- it, and it does not matter which: Postgres's clock decides.
CREATE FUNCTION cp.expire() RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_old     timestamptz := clock_timestamp() - interval '1 hour';
    v_rev     bigint;
    v_record  text;
    v_n       bigint := 0;
    v_through bigint;
BEGIN
    IF NOT EXISTS (SELECT FROM cp.lease l WHERE l.expires_at <= clock_timestamp())
       AND NOT EXISTS (SELECT FROM cp.kv k WHERE k.deleted_at < v_old) THEN
        RETURN;
    END IF;
    v_rev := cp.lock();
    FOR v_record IN
        UPDATE cp.lease l SET holder = NULL, expires_at = NULL WHERE l.expires_at <= clock_timestamp() RETURNING l.record
    LOOP
        v_n := v_n + cp.erase(v_record, '', v_rev + 1);
    END LOOP;
    IF v_n > 0 THEN
        PERFORM cp.bump(v_rev + 1);
    END IF;
    WITH gone AS (DELETE FROM cp.kv k WHERE k.deleted_at < v_old RETURNING k.mod_rev)
    SELECT max(g.mod_rev) INTO v_through FROM gone g;
    IF v_through IS NOT NULL THEN
        UPDATE cp.meta SET compacted = greatest(compacted, v_through);
    END IF;
END $$;

-- campaign takes the lease of p_inst if it is free, and returns the new epoch; otherwise r_epoch is NULL, with who holds
-- it and for how long at most. The same token gets the same epoch again, so a caller whose answer was lost asks again.
-- p_record is the key that goes with the lease; one left by the previous holder goes now.
CREATE FUNCTION cp.campaign(p_inst text, p_token text, p_who text, p_record text, p_ttl_ms bigint)
RETURNS TABLE (r_epoch bigint, r_who text, r_left_ms bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rev   bigint;
    v_now   timestamptz;
    v_until timestamptz;
    v_lease cp.lease;
    v_n     bigint;
BEGIN
    PERFORM cp.demand_self(p_inst);
    PERFORM cp.demand_access(p_record, '', true);
    IF p_token IS NULL OR p_token = '' OR p_ttl_ms IS NULL OR p_ttl_ms <= 0 THEN
        RAISE invalid_parameter_value USING MESSAGE = 'a campaign needs a token and a positive ttl';
    END IF;
    v_rev := cp.lock();
    SELECT l.* INTO v_lease FROM cp.lease l WHERE l.inst = p_inst FOR UPDATE;
    v_now := clock_timestamp();
    v_until := v_now + p_ttl_ms * interval '1 millisecond';
    IF v_lease.holder = p_token THEN
        UPDATE cp.lease l SET expires_at = v_until WHERE l.inst = p_inst;
        RETURN QUERY SELECT v_lease.epoch, p_who, p_ttl_ms;
        RETURN;
    END IF;
    IF v_lease.expires_at > v_now THEN
        RETURN QUERY SELECT NULL::bigint, v_lease.who, ceil(extract(epoch FROM v_lease.expires_at - v_now) * 1000)::bigint;
        RETURN;
    END IF;
    INSERT INTO cp.lease AS l (inst, epoch, holder, who, record, expires_at)
    VALUES (p_inst, 1, p_token, p_who, p_record, v_until)
    ON CONFLICT (inst) DO UPDATE SET epoch = l.epoch + 1, holder = excluded.holder, who = excluded.who,
        record = excluded.record, expires_at = excluded.expires_at;
    v_n := cp.erase(p_record, '', v_rev + 1);
    IF v_lease.record <> p_record THEN
        v_n := v_n + cp.erase(v_lease.record, '', v_rev + 1);
    END IF;
    IF v_n > 0 THEN
        PERFORM cp.bump(v_rev + 1);
    END IF;
    RETURN QUERY SELECT coalesce(v_lease.epoch, 0) + 1, p_who, p_ttl_ms;
END $$;

-- renew moves the end of the lease. False: this token no longer holds it. It takes neither the lock nor a revision.
CREATE FUNCTION cp.renew(p_inst text, p_token text, p_ttl_ms bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM cp.demand_self(p_inst);
    UPDATE cp.lease l SET expires_at = clock_timestamp() + p_ttl_ms * interval '1 millisecond'
    WHERE l.inst = p_inst AND l.holder = p_token;
    RETURN FOUND;
END $$;

-- resign gives the lease up at once, with its record. Nothing happens if this token does not hold it.
CREATE FUNCTION cp.resign(p_inst text, p_token text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rev    bigint;
    v_record text;
BEGIN
    PERFORM cp.demand_self(p_inst);
    v_rev := cp.lock();
    UPDATE cp.lease l SET holder = NULL, expires_at = NULL WHERE l.inst = p_inst AND l.holder = p_token RETURNING l.record INTO v_record;
    IF FOUND AND cp.erase(v_record, '', v_rev + 1) > 0 THEN
        PERFORM cp.bump(v_rev + 1);
    END IF;
END $$;

-- raise is for the owner, after the database was restored from a backup and before anything that uses it starts
-- (E25-D011): readers and shims remember higher revisions and epochs than the backup has. It moves both past anything
-- used since, clears every lease, and changes the store's id, which makes every reader list again.
CREATE FUNCTION cp.raise(p_by bigint) RETURNS bigint
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rev bigint;
    v_l   cp.lease;
BEGIN
    IF p_by IS NULL OR p_by <= 0 THEN
        RAISE invalid_parameter_value USING MESSAGE = 'raise needs a positive number';
    END IF;
    v_rev := cp.lock() + p_by;
    FOR v_l IN SELECT * FROM cp.lease LOOP
        PERFORM cp.erase(v_l.record, '', v_rev);
    END LOOP;
    UPDATE cp.lease SET epoch = epoch + p_by, holder = NULL, expires_at = NULL;
    DELETE FROM cp.kv WHERE deleted_at IS NOT NULL;
    UPDATE cp.meta SET id = gen_random_uuid(), compacted = v_rev;
    PERFORM cp.bump(v_rev);
    RETURN v_rev;
END $$;

-- The functions check their caller, so everyone may call these five; the rest is for the owner.
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA cp FROM PUBLIC;
GRANT USAGE ON SCHEMA cp TO PUBLIC;
GRANT EXECUTE ON FUNCTION
    cp.txn(text, bigint, text[], text[], text[], bigint[], bytea[], boolean[], text[], text[], text[], bytea[]),
    cp.read(text, text, bigint),
    cp.campaign(text, text, text, text, bigint),
    cp.renew(text, text, bigint),
    cp.resign(text, text)
TO PUBLIC;
