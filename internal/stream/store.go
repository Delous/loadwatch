package stream

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

type Store struct {
	DB        *redis.Client
	Threshold float64
}

func keys(source string) (string, string) {
	return "load:" + source, "summary:" + source
}

// MULTI/EXEC даёт каждой реплике снимок окна на момент её записи.
func (s Store) Append(ctx context.Context, source string, p Sample) (Report, error) {
	key, cache := keys(source)
	raw, err := json.Marshal([3]any{p.Timestamp, *p.CPU, *p.RPS})
	if err != nil {
		return Report{}, err
	}
	tx := s.DB.TxPipeline()
	tx.LPush(ctx, key, raw)
	tx.LTrim(ctx, key, 0, window)
	tx.Expire(ctx, key, time.Hour)
	tx.Del(ctx, cache)
	rows := tx.LRange(ctx, key, 0, window)
	if _, err := tx.Exec(ctx); err != nil {
		return Report{}, err
	}
	return analyze(rows.Val(), s.Threshold)
}

func (s Store) Read(ctx context.Context, source string, bypass bool) (Report, string, error) {
	key, cache := keys(source)
	var r Report
	if !bypass {
		data, err := s.DB.Get(ctx, cache).Bytes()
		if err == nil && json.Unmarshal(data, &r) == nil {
			r.HighLoad = r.Samples == window && r.RPS.Forecast > s.Threshold
			return r, "HIT", nil
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			return r, "", err
		}
	}
	read := func(db redis.Cmdable) error {
		rows, err := db.LRange(ctx, key, 0, window).Result()
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return redis.Nil
		}
		r, err = analyze(rows, s.Threshold)
		return err
	}
	if bypass {
		err := read(s.DB)
		return r, "BYPASS", err
	}
	// Если во время расчёта пришла новая точка, ответ остаётся
	// корректным для своего снимка, но сохранять его уже нельзя.
	err := s.DB.Watch(ctx, func(tx *redis.Tx) error {
		if err := read(tx); err != nil {
			return err
		}
		ttl, err := tx.PTTL(ctx, key).Result()
		if err != nil || ttl < time.Second {
			return err
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Set(ctx, cache, raw, min(ttl-time.Millisecond, 30*time.Second))
			return nil
		})
		return err
	}, key)
	if errors.Is(err, redis.TxFailedErr) {
		err = nil
	}
	return r, "MISS", err
}
