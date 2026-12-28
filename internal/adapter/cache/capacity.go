package cache

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"zion/internal/domain"
	"zion/internal/usecase"
)

// Keys, all below "<prefix>:<epoch>:":
//
//	ready       set once the epoch is completely filled
//	cap:<id>    hash: total, reserved
//	req:<id>    hash: c = capacity id, s = r (reserved) | x (cancelled),
//	            pr / px = event of the reserve / cancel: "done", or the time
//	            in ms until which one caller has the right to publish it
//
// The scripts touch several keys, so this needs a single Redis (with or
// without replicas), not Redis Cluster.
func (r *Redis) key(epoch uint64, name string) string {
	return fmt.Sprintf("%s:%d:%s", r.prefix, epoch, name)
}
func (r *Redis) capKey(epoch, id uint64) string {
	return r.key(epoch, "cap:"+strconv.FormatUint(id, 10))
}
func (r *Redis) reqKey(epoch uint64, id string) string { return r.key(epoch, "req:"+id) }

// KEYS: ready, cap, req. ARGV: capacity id, lease ms.
const claimLua = `
if redis.call('EXISTS', KEYS[1]) == 0 then return 'notready' end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local lease = string.format('%.0f', now + ARGV[2])
local function claim(field)
  local p = redis.call('HGET', KEYS[3], field)
  if p == 'done' then return 'done' end
  if p and tonumber(p) > now then return 'wait' end
  redis.call('HSET', KEYS[3], field, lease)
  return 'own'
end
local req = redis.call('HMGET', KEYS[3], 'c', 's')
`

var decideScripts = map[domain.TransactionType]*redis.Script{
	domain.Reserve: redis.NewScript(claimLua + `
if req[1] then
  if req[1] ~= ARGV[1] then return 'used' end
  if req[2] == 'x' then return 'cancelled' end
  return claim('pr')
end
local cap = redis.call('HMGET', KEYS[2], 'total', 'reserved')
if not cap[1] then return 'missing' end
if tonumber(cap[2]) >= tonumber(cap[1]) then return 'full' end
redis.call('HINCRBY', KEYS[2], 'reserved', 1)
redis.call('HSET', KEYS[3], 'c', ARGV[1], 's', 'r', 'pr', lease)
return 'own'
`),
	domain.Cancel: redis.NewScript(claimLua + `
if not req[1] or req[1] ~= ARGV[1] then return 'notfound' end
if req[2] == 'x' then return claim('px') end
redis.call('HINCRBY', KEYS[2], 'reserved', -1)
redis.call('HSET', KEYS[3], 's', 'x', 'px', lease)
return 'own'
`),
}

// Only touches a request that exists, so a late call can't create half a hash.
var setPublishScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]) end
return 1`)

var loadScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('HSET', KEYS[1], 'total', ARGV[1], 'reserved', ARGV[2]) end
return 1`)

var setTotalScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('HSET', KEYS[1], 'total', ARGV[1]) end
return 1`)

func publishField(typ domain.TransactionType) string {
	if typ == domain.Cancel {
		return "px"
	}
	return "pr"
}

func (r *Redis) Decide(ctx context.Context, typ domain.TransactionType, epoch, capacityID uint64, requestID string, lease time.Duration) (usecase.Outcome, error) {
	keys := []string{r.key(epoch, "ready"), r.capKey(epoch, capacityID), r.reqKey(epoch, requestID)}
	out, err := decideScripts[typ].Run(ctx, r.data, keys, strconv.FormatUint(capacityID, 10), lease.Milliseconds()).Text()
	return usecase.Outcome(out), err
}

func (r *Redis) Published(ctx context.Context, typ domain.TransactionType, epoch uint64, requestID string) error {
	return setPublishScript.Run(ctx, r.data, []string{r.reqKey(epoch, requestID)}, publishField(typ), "done").Err()
}

func (r *Redis) Release(ctx context.Context, typ domain.TransactionType, epoch uint64, requestID string) error {
	return setPublishScript.Run(ctx, r.data, []string{r.reqKey(epoch, requestID)}, publishField(typ), 0).Err()
}

func (r *Redis) Load(ctx context.Context, epoch uint64, c domain.Capacity) error {
	return loadScript.Run(ctx, r.data, []string{r.capKey(epoch, c.ID)}, c.TotalCapacity, c.ReservedCapacity).Err()
}

func (r *Redis) SetTotal(ctx context.Context, epoch, capacityID uint64, total uint32) error {
	return setTotalScript.Run(ctx, r.data, []string{r.capKey(epoch, capacityID)}, total).Err()
}

// FillRequests expects transactions in id order: a cancel comes after its reserve.
func (r *Redis) FillRequests(ctx context.Context, epoch uint64, txs []domain.CapacityTransaction) error {
	_, err := r.admin.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, t := range txs {
			key, c := r.reqKey(epoch, t.RequestID), strconv.FormatUint(t.CapacityID, 10)
			if t.Type == domain.Cancel {
				p.HSet(ctx, key, "c", c, "s", "x", "px", "done")
			} else {
				p.HSet(ctx, key, "c", c, "s", "r", "pr", "done")
			}
		}
		return nil
	})
	return err
}

func (r *Redis) FillCapacities(ctx context.Context, epoch uint64, cs []domain.Capacity) error {
	_, err := r.admin.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, c := range cs {
			p.HSet(ctx, r.capKey(epoch, c.ID), "total", c.TotalCapacity, "reserved", c.ReservedCapacity)
		}
		return nil
	})
	return err
}

func (r *Redis) MarkReady(ctx context.Context, epoch uint64) error {
	return r.admin.Set(ctx, r.key(epoch, "ready"), 1, 0).Err()
}

func (r *Redis) Cleanup(ctx context.Context, keep uint64) error {
	it := r.admin.Scan(ctx, 0, r.prefix+":*", 1000).Iterator()
	var old []string
	flush := func() error {
		if len(old) == 0 {
			return nil
		}
		err := r.admin.Unlink(ctx, old...).Err()
		old = old[:0]
		return err
	}
	for it.Next(ctx) {
		rest := strings.TrimPrefix(it.Val(), r.prefix+":")
		num, _, _ := strings.Cut(rest, ":")
		epoch, err := strconv.ParseUint(num, 10, 64)
		if err != nil || epoch >= keep {
			continue
		}
		if old = append(old, it.Val()); len(old) == 1000 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := it.Err(); err != nil {
		return err
	}
	return flush()
}
