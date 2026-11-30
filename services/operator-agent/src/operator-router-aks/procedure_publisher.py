"""Reviewed publisher operations; never imported by the read-only runtime."""

from __future__ import annotations

from datetime import datetime, timezone

from procedure_corpus import CorpusInvalid
from procedure_release import MAX_CONTROL_BYTES, MAX_GENERATION, Keys, validate_control, validate_release

# Every key (including the notification channel) shares the same Redis hash tag.
# All fallible policy/type checks precede mutation; PUBLISH failure is reported
# without pretending that an already committed authoritative update was undone.
COMMIT_LUA = r"""
local expected = tonumber(ARGV[1])
local action, revision, raw = ARGV[2], ARGV[3], ARGV[4]
local active_type = redis.call('TYPE', KEYS[1]).ok
local revoked_type = redis.call('TYPE', KEYS[2]).ok
local release_type = redis.call('TYPE', KEYS[3]).ok
if (active_type ~= 'none' and active_type ~= 'string')
    or (revoked_type ~= 'none' and revoked_type ~= 'set')
    or (release_type ~= 'none' and release_type ~= 'string') then
    return redis.error_reply('INVALID_AUTHORITY_TYPE')
end
local current = nil
local generation = 0
if active_type == 'string' then
    if redis.call('STRLEN', KEYS[1]) > 1024 then
        return redis.error_reply('INVALID_CONTROL')
    end
    local active_raw = redis.call('GET', KEYS[1])
    if active_raw ~= ARGV[6] then return redis.error_reply('CAS_CONFLICT') end
    local ok, parsed = pcall(cjson.decode, active_raw)
    if not ok or type(parsed) ~= 'table' then
        return redis.error_reply('INVALID_CONTROL')
    end
    local fields = 0
    for _ in pairs(parsed) do fields = fields + 1 end
    if fields ~= 4 or parsed.format_version ~= 1
        or type(parsed.generation) ~= 'number' or parsed.generation < 1
        or parsed.generation % 1 ~= 0 or parsed.generation > 2147483647
        or type(parsed.revision) ~= 'string' or #parsed.revision ~= 64
        or not string.match(parsed.revision, '^[0-9a-f]+$')
        or (parsed.status ~= 'active' and parsed.status ~= 'withdrawn') then
        return redis.error_reply('INVALID_CONTROL')
    end
    current, generation = parsed, parsed.generation
    if redis.call('SISMEMBER', KEYS[2], '__initialized__') ~= 1 then
        return redis.error_reply('MISSING_REVOCATION_LEDGER')
    end
elseif revoked_type ~= 'none' then
    return redis.error_reply('MISSING_CONTROL')
end
if generation ~= expected or generation >= 2147483647 then
    return redis.error_reply('CAS_CONFLICT')
end
if action ~= 'publish' and action ~= 'rollback' and action ~= 'withdraw'
    and action ~= 'revoke' then
    return redis.error_reply('INVALID_ACTION')
end
if action == 'publish' or action == 'rollback' then
    if redis.call('SISMEMBER', KEYS[2], revision) == 1 then
        return redis.error_reply('RELEASE_REVOKED')
    end
    if action == 'rollback' and release_type ~= 'string' then
        return redis.error_reply('ROLLBACK_RELEASE_MISSING')
    end
    if release_type == 'string' then
        if redis.call('STRLEN', KEYS[3]) > 1048576
            or redis.call('GET', KEYS[3]) ~= raw then
            return redis.error_reply('IMMUTABLE_CONFLICT')
        end
    end
    if tonumber(redis.call('TIME')[1]) >= tonumber(ARGV[5]) then
        return redis.error_reply('RELEASE_EXPIRED')
    end
else
    if current == nil then return redis.error_reply('MISSING_CONTROL') end
    if action == 'withdraw' and current.revision ~= revision then
        return redis.error_reply('WITHDRAW_REVISION_MISMATCH')
    end
end
local next_revision, status = revision, 'active'
if action == 'withdraw' or action == 'revoke' then
    next_revision = current.revision
    status = current.status
    if revision == current.revision then status = 'withdrawn' end
end
local control = cjson.encode({
    format_version=1, generation=generation+1, revision=next_revision, status=status
})
if not redis.acl_check_cmd('SET', KEYS[1], control)
    or not redis.acl_check_cmd('SADD', KEYS[2], '__initialized__') then
    return redis.error_reply('AUTHORITATIVE_WRITE_DENIED')
end
if action == 'publish' and not redis.acl_check_cmd('SET', KEYS[3], raw, 'NX') then
    return redis.error_reply('AUTHORITATIVE_WRITE_DENIED')
end
if (action == 'withdraw' or action == 'revoke')
    and not redis.acl_check_cmd('SADD', KEYS[2], revision) then
    return redis.error_reply('AUTHORITATIVE_WRITE_DENIED')
end
if action == 'publish' then redis.call('SET', KEYS[3], raw, 'NX') end
redis.call('SADD', KEYS[2], '__initialized__')
if action == 'withdraw' or action == 'revoke' then
    redis.call('SADD', KEYS[2], revision)
end
redis.call('SET', KEYS[1], control)
local notification = redis.pcall('PUBLISH', KEYS[4], next_revision)
return {generation+1, type(notification) == 'number' and 1 or 0}
"""


class Publisher:
    def __init__(self, client, keys: Keys, *, wall_clock=None):
        self.client, self.keys = client, keys
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))

    def commit(self, action, *, expected_generation, raw=None, revision=None):
        if (
            type(expected_generation) is not int
            or not 0 <= expected_generation < MAX_GENERATION
            or action not in ("publish", "rollback", "withdraw", "revoke")
        ):
            raise CorpusInvalid("Invalid publishing command or expected generation")
        deadline = 0
        if action in ("publish", "rollback"):
            release = validate_release(
                raw, self.keys.source, self.keys.organization, now=self._wall_clock(),
            )
            revision, raw = release.revision, release.raw
            deadline = int(release.valid_until.timestamp())
        release_key = self.keys.release(revision)
        try:
            active = self.client.getrange(self.keys.active, 0, MAX_CONTROL_BYTES)
            if active:
                control = validate_control(active)
                if control.generation != expected_generation:
                    raise CorpusInvalid("Control generation conflict")
            result = self.client.eval(
                COMMIT_LUA, 4, self.keys.active, self.keys.revoked, release_key,
                self.keys.channel, expected_generation, action, revision, raw or b"",
                deadline, active,
            )
        except Exception:
            # Never print SDK exceptions: they can contain endpoint/auth context.
            # A response lost after commit has an UNKNOWN outcome, not a rollback.
            raise CorpusInvalid(
                "Publish rejected or outcome unknown; inspect scoped control before retrying"
            ) from None
        return {
            "action": action, "revision": revision, "generation": int(result[0]),
            "notification_published": bool(result[1]), "scope": self.keys.prefix,
            "committed": True,
        }
